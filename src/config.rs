use std::net::IpAddr;
use std::sync::{atomic::AtomicBool, Arc};
use std::time::Duration;

use redis::aio::ConnectionManager;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

use crate::infra::{
    cache::sync_products_cache_version, circuit_breaker::CircuitBreaker,
    order_events::OrderEventHub,
};

const MIN_SECRET_LEN: usize = 32;

#[derive(Clone)]
pub struct Config {
    pub app_host: String,
    pub app_port: u16,
    pub database_url: String,
    pub redis_url: String,
    pub db_max_connections: u32,
    pub run_migrations: bool,
    pub jwt_access_secret: String,
    pub jwt_refresh_secret: String,
    pub webhook_hmac_secret: String,
    pub payment_gateway_url: String,
    pub payment_gateway_status_url: String,
    pub allowed_origin: String,
    pub enable_mock_gateway: bool,
    /// Reverse proxies whose `X-Forwarded-For` header is trusted for client IP detection.
    pub trusted_proxies: Vec<IpAddr>,
}

const REDACTED: &str = "[REDACTED]";

/// Replaces the password in a `scheme://user:password@host/...` URL with `[REDACTED]`.
fn redact_url_password(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let Some((credentials, host)) = rest.rsplit_once('@') else {
        return url.to_string();
    };
    match credentials.split_once(':') {
        Some((user, _password)) => format!("{scheme}://{user}:{REDACTED}@{host}"),
        None => url.to_string(),
    }
}

// Hand-written so secrets never reach logs or panic messages via `{:?}`.
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("app_host", &self.app_host)
            .field("app_port", &self.app_port)
            .field("database_url", &redact_url_password(&self.database_url))
            .field("redis_url", &redact_url_password(&self.redis_url))
            .field("db_max_connections", &self.db_max_connections)
            .field("run_migrations", &self.run_migrations)
            .field("jwt_access_secret", &REDACTED)
            .field("jwt_refresh_secret", &REDACTED)
            .field("webhook_hmac_secret", &REDACTED)
            .field("payment_gateway_url", &self.payment_gateway_url)
            .field(
                "payment_gateway_status_url",
                &self.payment_gateway_status_url,
            )
            .field("allowed_origin", &self.allowed_origin)
            .field("enable_mock_gateway", &self.enable_mock_gateway)
            .field("trusted_proxies", &self.trusted_proxies)
            .finish()
    }
}

/// Parses a comma-separated list of IP addresses (empty entries are ignored).
pub fn parse_trusted_proxies(raw: &str) -> Result<Vec<IpAddr>, String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            s.parse::<IpAddr>()
                .map_err(|_| format!("TRUSTED_PROXIES contains an invalid IP address: {s}"))
        })
        .collect()
}

impl Config {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let app_host = std::env::var("APP_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let app_port = std::env::var("APP_PORT")
            .unwrap_or_else(|_| "8080".to_string())
            .parse::<u16>()?;
        let database_url = std::env::var("DATABASE_URL")?;
        let redis_url = std::env::var("REDIS_URL")?;
        let db_max_connections = std::env::var("DB_MAX_CONNECTIONS")
            .unwrap_or_else(|_| "20".to_string())
            .parse::<u32>()?;
        let run_migrations = std::env::var("RUN_MIGRATIONS")
            .ok()
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
            .unwrap_or(true);
        let jwt_access_secret = std::env::var("JWT_ACCESS_SECRET")?;
        let jwt_refresh_secret = std::env::var("JWT_REFRESH_SECRET")?;
        let webhook_hmac_secret = std::env::var("WEBHOOK_HMAC_SECRET")?;
        let payment_gateway_url = std::env::var("PAYMENT_GATEWAY_URL")
            .unwrap_or_else(|_| format!("http://{app_host}:{app_port}/mock/gateway/charge"));
        let payment_gateway_status_url = std::env::var("PAYMENT_GATEWAY_STATUS_URL")
            .unwrap_or_else(|_| format!("http://{app_host}:{app_port}/mock/gateway/status"));
        let allowed_origin =
            std::env::var("ALLOWED_ORIGIN").unwrap_or_else(|_| "http://localhost:3000".to_string());
        let enable_mock_gateway = std::env::var("ENABLE_MOCK_GATEWAY")
            .ok()
            .and_then(|v| match v.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => Some(true),
                "false" | "0" | "no" => Some(false),
                _ => None,
            })
            .unwrap_or(cfg!(debug_assertions));
        let trusted_proxies =
            parse_trusted_proxies(&std::env::var("TRUSTED_PROXIES").unwrap_or_default())?;

        let config = Self {
            app_host,
            app_port,
            database_url,
            redis_url,
            db_max_connections,
            run_migrations,
            jwt_access_secret,
            jwt_refresh_secret,
            webhook_hmac_secret,
            payment_gateway_url,
            payment_gateway_status_url,
            allowed_origin,
            enable_mock_gateway,
            trusted_proxies,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.db_max_connections == 0 {
            return Err("DB_MAX_CONNECTIONS must be at least 1".into());
        }
        if self.jwt_access_secret.len() < MIN_SECRET_LEN {
            return Err(format!(
                "JWT_ACCESS_SECRET must be at least {MIN_SECRET_LEN} characters"
            ));
        }
        if self.jwt_refresh_secret.len() < MIN_SECRET_LEN {
            return Err(format!(
                "JWT_REFRESH_SECRET must be at least {MIN_SECRET_LEN} characters"
            ));
        }
        if self.webhook_hmac_secret.len() < MIN_SECRET_LEN {
            return Err(format!(
                "WEBHOOK_HMAC_SECRET must be at least {MIN_SECRET_LEN} characters"
            ));
        }
        if self.database_url.trim().is_empty() {
            return Err("DATABASE_URL must not be empty".into());
        }
        if self.redis_url.trim().is_empty() {
            return Err("REDIS_URL must not be empty".into());
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct AppState {
    pub config: Config,
    pub db: PgPool,
    pub redis: ConnectionManager,
    pub is_shutting_down: Arc<AtomicBool>,
    pub http: reqwest::Client,
    pub gateway_cb: CircuitBreaker,
    pub order_events: OrderEventHub,
}

impl AppState {
    pub async fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let config = Config::from_env()?;

        let db = PgPoolOptions::new()
            .max_connections(config.db_max_connections)
            .connect(&config.database_url)
            .await?;

        let client = redis::Client::open(config.redis_url.as_str())?;
        let redis = ConnectionManager::new(client).await?;
        sync_products_cache_version(&redis).await;

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;

        let gateway_cb = CircuitBreaker::new("payment_gateway", 5, Duration::from_secs(30));
        let order_events = OrderEventHub::default();

        Ok(Self {
            config,
            db,
            redis,
            is_shutting_down: Arc::new(AtomicBool::new(false)),
            http,
            gateway_cb,
            order_events,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_config() -> Config {
        Config {
            app_host: "127.0.0.1".into(),
            app_port: 8080,
            database_url: "postgres://user:pass@localhost:5432/db".into(),
            redis_url: "redis://localhost:6379/0".into(),
            db_max_connections: 10,
            run_migrations: true,
            jwt_access_secret: "a".repeat(32),
            jwt_refresh_secret: "b".repeat(32),
            webhook_hmac_secret: "c".repeat(32),
            payment_gateway_url: "http://localhost:8080/mock/gateway/charge".into(),
            payment_gateway_status_url: "http://localhost:8080/mock/gateway/status".into(),
            allowed_origin: "http://localhost:3000".into(),
            enable_mock_gateway: true,
            trusted_proxies: Vec::new(),
        }
    }

    #[test]
    fn config_accepts_valid_values() {
        assert!(valid_config().validate().is_ok());
    }

    #[test]
    fn debug_output_redacts_secrets_and_url_passwords() {
        let mut cfg = valid_config();
        cfg.database_url = "postgres://payvault:db-pass-123@localhost:5432/db".into();
        cfg.redis_url = "redis://:redis-pass-456@localhost:6379/0".into();
        let out = format!("{cfg:?}");

        for secret in [
            cfg.jwt_access_secret.as_str(),
            cfg.jwt_refresh_secret.as_str(),
            cfg.webhook_hmac_secret.as_str(),
            "db-pass-123",
            "redis-pass-456",
        ] {
            assert!(!out.contains(secret), "leaked {secret} in {out}");
        }
        assert!(out.contains("postgres://payvault:[REDACTED]@localhost:5432/db"));
        assert!(out.contains("redis://:[REDACTED]@localhost:6379/0"));
    }

    #[test]
    fn redact_url_password_leaves_urls_without_password_untouched() {
        assert_eq!(
            redact_url_password("redis://localhost:6379/0"),
            "redis://localhost:6379/0"
        );
        assert_eq!(
            redact_url_password("postgres://user@host/db"),
            "postgres://user@host/db"
        );
    }

    #[test]
    fn trusted_proxies_parse_ip_list_and_reject_garbage() {
        assert_eq!(parse_trusted_proxies("").unwrap(), Vec::<IpAddr>::new());
        assert_eq!(
            parse_trusted_proxies(" 10.0.0.1, ::1 ,").unwrap(),
            vec![
                "10.0.0.1".parse::<IpAddr>().unwrap(),
                "::1".parse::<IpAddr>().unwrap()
            ]
        );
        assert!(parse_trusted_proxies("10.0.0.1,not-an-ip").is_err());
    }

    #[test]
    fn config_rejects_short_secrets_and_zero_pool() {
        let mut cfg = valid_config();
        cfg.jwt_access_secret = "too-short".into();
        assert!(cfg.validate().is_err());

        let mut cfg = valid_config();
        cfg.jwt_refresh_secret = "too-short".into();
        assert!(cfg.validate().is_err());

        let mut cfg = valid_config();
        cfg.webhook_hmac_secret = "too-short".into();
        assert!(cfg.validate().is_err());

        let mut cfg = valid_config();
        cfg.db_max_connections = 0;
        assert!(cfg.validate().is_err());
    }
}

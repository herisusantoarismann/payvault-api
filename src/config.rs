use redis::aio::ConnectionManager;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::sync::{atomic::AtomicBool, Arc};
use std::time::Duration;

use crate::infra::circuit_breaker::CircuitBreaker;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub redis: ConnectionManager,
    pub redis_url: String,
    pub is_shutting_down: Arc<AtomicBool>,
    pub jwt_access_secret: String,
    pub jwt_refresh_secret: String,
    pub webhook_hmac_secret: String,
    pub http: reqwest::Client,
    pub payment_gateway_url: String,
    pub payment_gateway_status_url: String,
    pub allowed_origin: String,
    pub gateway_cb: CircuitBreaker,
}

impl AppState {
    pub async fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let database_url = std::env::var("DATABASE_URL")?;
        let redis_url = std::env::var("REDIS_URL")?;
        let db_max_connections = std::env::var("DB_MAX_CONNECTIONS")
            .unwrap_or_else(|_| "20".to_string())
            .parse::<u32>()?;
        let jwt_access_secret = std::env::var("JWT_ACCESS_SECRET")?;
        let jwt_refresh_secret = std::env::var("JWT_REFRESH_SECRET")?;
        let webhook_hmac_secret = std::env::var("WEBHOOK_HMAC_SECRET")?;
        let app_host = std::env::var("APP_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let app_port = std::env::var("APP_PORT").unwrap_or_else(|_| "8080".to_string());
        let payment_gateway_url = std::env::var("PAYMENT_GATEWAY_URL")
            .unwrap_or_else(|_| format!("http://{app_host}:{app_port}/mock/gateway/charge"));
        let payment_gateway_status_url = std::env::var("PAYMENT_GATEWAY_STATUS_URL")
            .unwrap_or_else(|_| format!("http://{app_host}:{app_port}/mock/gateway/status"));
        let allowed_origin = std::env::var("ALLOWED_ORIGIN")
            .unwrap_or_else(|_| "http://localhost:3000".to_string());

        let db = PgPoolOptions::new()
            .max_connections(db_max_connections)
            .connect(&database_url)
            .await?;

        let client = redis::Client::open(redis_url.as_str())?;
        let redis = ConnectionManager::new(client).await?;

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;

        let gateway_cb = CircuitBreaker::new("payment_gateway", 5, Duration::from_secs(30));

        Ok(Self {
            db,
            redis,
            redis_url,
            is_shutting_down: Arc::new(AtomicBool::new(false)),
            jwt_access_secret,
            jwt_refresh_secret,
            webhook_hmac_secret,
            http,
            payment_gateway_url,
            payment_gateway_status_url,
            allowed_origin,
            gateway_cb,
        })
    }
}

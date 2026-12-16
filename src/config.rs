use redis::aio::ConnectionManager;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::sync::{atomic::AtomicBool, Arc};

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub redis: ConnectionManager,
    pub is_shutting_down: Arc<AtomicBool>,
    pub jwt_access_secret: String,
    pub jwt_refresh_secret: String,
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

        let db = PgPoolOptions::new()
            .max_connections(db_max_connections)
            .connect(&database_url)
            .await?;

        let client = redis::Client::open(redis_url)?;
        let redis = ConnectionManager::new(client).await?;

        Ok(Self {
            db,
            redis,
            is_shutting_down: Arc::new(AtomicBool::new(false)),
            jwt_access_secret,
            jwt_refresh_secret,
        })
    }
}

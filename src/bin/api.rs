use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use payvault_api::{build_app, config::AppState};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load .env if present (ignore if missing in production environments).
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let host = std::env::var("APP_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("APP_PORT").unwrap_or_else(|_| "8080".to_string());
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let state = AppState::from_env().await?;
    let shutdown_flag = state.is_shutting_down.clone();

    let listener = TcpListener::bind(addr).await?;
    tracing::info!("API server listening on http://{addr}");
    tracing::info!("Swagger UI available at http://{addr}/docs");

    axum::serve(listener, build_app(state))
        .with_graceful_shutdown(shutdown_signal(shutdown_flag))
        .await?;

    Ok(())
}

async fn shutdown_signal(shutdown_flag: Arc<AtomicBool>) {
    if let Err(err) = tokio::signal::ctrl_c().await {
        tracing::error!("Failed to install Ctrl+C handler: {err}");
        return;
    }
    shutdown_flag.store(true, Ordering::SeqCst);

    tracing::info!("Shutdown signal received, stopping server...");
}

use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use payvault_api::{
    build_app,
    config::AppState,
    infra::{cache::spawn_l1_invalidation_listener, order_events::spawn_order_event_listener},
};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load .env if present (ignore if missing in production environments).
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let host = std::env::var("APP_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("APP_PORT").unwrap_or_else(|_| "8080".to_string());
    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let state = AppState::from_env().await?;
    let run_migrations = std::env::var("RUN_MIGRATIONS")
        .ok()
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
        .unwrap_or(true);
    if run_migrations {
        sqlx::migrate!("./migrations").run(&state.db).await?;
        tracing::info!("Database migrations applied");
    }
    let shutdown_flag = state.is_shutting_down.clone();

    spawn_l1_invalidation_listener(state.redis_url.clone(), shutdown_flag.clone());
    spawn_order_event_listener(
        state.redis_url.clone(),
        state.order_events.clone(),
        shutdown_flag.clone(),
    );

    let listener = TcpListener::bind(addr).await?;
    tracing::info!("API server listening on http://{addr}");
    tracing::info!("Swagger UI available at http://{addr}/docs");

    axum::serve(listener, build_app(state))
        .with_graceful_shutdown(shutdown_signal(shutdown_flag))
        .await?;

    Ok(())
}

async fn shutdown_signal(shutdown_flag: Arc<AtomicBool>) {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!("Failed to install Ctrl+C handler: {err}");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!("Failed to install SIGTERM handler: {err}");
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }

    shutdown_flag.store(true, Ordering::SeqCst);
    tracing::info!("Shutdown signal received, stopping server...");
}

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
    dotenvy::dotenv().ok();

    // `api healthcheck` is used by the container healthcheck: the slim runtime image has no
    // curl, so the binary probes its own readiness endpoint and reports via the exit code.
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        std::process::exit(if healthcheck().await { 0 } else { 1 });
    }

    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let state = AppState::from_env().await?;
    let addr: SocketAddr =
        format!("{}:{}", state.config.app_host, state.config.app_port).parse()?;
    if state.config.run_migrations {
        sqlx::migrate!("./migrations").run(&state.db).await?;
        tracing::info!("Database migrations applied");
    }
    let shutdown_flag = state.is_shutting_down.clone();

    spawn_l1_invalidation_listener(
        state.redis.clone(),
        state.config.redis_url.clone(),
        shutdown_flag.clone(),
    );
    spawn_order_event_listener(
        state.config.redis_url.clone(),
        state.order_events.clone(),
        shutdown_flag.clone(),
    );

    let listener = TcpListener::bind(addr).await?;
    tracing::info!("API server listening on http://{addr}");
    tracing::info!("Swagger UI available at http://{addr}/docs");

    axum::serve(
        listener,
        build_app(state).into_make_service_with_connect_info::<SocketAddr>(),
    )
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

async fn healthcheck() -> bool {
    let port = std::env::var("APP_PORT").unwrap_or_else(|_| "8080".to_string());
    let url = format!("http://127.0.0.1:{port}/readyz");
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()
    else {
        return false;
    };
    matches!(client.get(&url).send().await, Ok(resp) if resp.status().is_success())
}

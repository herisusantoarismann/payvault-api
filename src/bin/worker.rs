use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use payvault_api::{
    config::AppState,
    services::worker::{
        audit_ledger, cleanup_idempotency_keys, cleanup_sent_outbox_events, process_outbox_batch,
        reconcile_stale_orders,
    },
};
use tracing_subscriber::EnvFilter;

const OUTBOX_POLL_INTERVAL: Duration = Duration::from_secs(2);
const CRON_INTERVAL: Duration = Duration::from_secs(60);

async fn shutdown_signal(flag: Arc<AtomicBool>) {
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

    flag.store(true, Ordering::SeqCst);
    tracing::info!("Worker shutdown signal received, exiting...");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let state = AppState::from_env().await?;
    let shutdown_flag = state.is_shutting_down.clone();
    tokio::spawn(shutdown_signal(shutdown_flag.clone()));

    tracing::info!("PayVault worker started");

    let mut outbox_tick = tokio::time::interval(OUTBOX_POLL_INTERVAL);
    let mut cron_tick = tokio::time::interval(CRON_INTERVAL);

    while !shutdown_flag.load(Ordering::SeqCst) {
        tokio::select! {
            _ = outbox_tick.tick() => {
                if let Err(err) = process_outbox_batch(&state).await {
                    tracing::error!(error = %err, "Outbox poller error");
                }
            }
            _ = cron_tick.tick() => {
                if let Err(err) = reconcile_stale_orders(&state).await {
                    tracing::error!(error = %err, "Order reconciliation error");
                }
                if let Err(err) = cleanup_idempotency_keys(&state).await {
                    tracing::error!(error = %err, "Idempotency cleanup error");
                }
                if let Err(err) = cleanup_sent_outbox_events(&state).await {
                    tracing::error!(error = %err, "Outbox cleanup error");
                }
                if let Err(err) = audit_ledger(&state).await {
                    tracing::error!(error = %err, "Ledger audit error");
                }
            }
        }
    }

    tracing::info!("PayVault worker stopped");
    Ok(())
}

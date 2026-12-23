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
        audit_ledger, cleanup_idempotency_keys, cleanup_sent_outbox_events, drain_outbox,
        reconcile_stale_orders,
    },
};
use tokio::{sync::watch, time::MissedTickBehavior};
use tracing_subscriber::EnvFilter;

const OUTBOX_POLL_INTERVAL: Duration = Duration::from_secs(2);
const CRON_INTERVAL: Duration = Duration::from_secs(60);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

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

    // Outbox and cron jobs run as independent tasks so a long reconciliation pass never
    // stalls receipt delivery (and vice versa).
    let (stop_tx, stop_rx) = watch::channel(false);

    let outbox_task = {
        let state = state.clone();
        let mut stop = stop_rx.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(OUTBOX_POLL_INTERVAL);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = stop.changed() => break,
                }
                if let Err(err) = drain_outbox(&state).await {
                    tracing::error!(error = %err, "Outbox poller error");
                }
            }
        })
    };

    let cron_task = {
        let state = state.clone();
        let mut stop = stop_rx;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(CRON_INTERVAL);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = stop.changed() => break,
                }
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
        })
    };

    // On shutdown, wake both jobs; each finishes its current iteration and then exits.
    while !shutdown_flag.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _ = stop_tx.send(true);
    for task in [outbox_task, cron_task] {
        if tokio::time::timeout(SHUTDOWN_GRACE, task).await.is_err() {
            tracing::warn!("Worker job did not finish within shutdown grace period");
        }
    }

    tracing::info!("PayVault worker stopped");
    Ok(())
}

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use payvault_api::{
    config::AppState,
    infra::{
        cache::invalidate_products,
        idempotency::{
            clear_redis_idempotency_lock, complete_order_idempotency_keys,
            fail_order_idempotency_keys, IdempotencyStatus,
        },
        order_events::publish_order_event,
    },
    routes::{
        mock_gateway::MockStatusResponse,
        orders::{restore_order_stock, OrderStatus},
    },
};
use serde_json::Value;
use sqlx::FromRow;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const MAX_OUTBOX_ATTEMPTS: i32 = 5;
const OUTBOX_BATCH_SIZE: i64 = 10;
const OUTBOX_LEASE_SECS: f64 = 30.0;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_secs(2);
const CRON_INTERVAL: Duration = Duration::from_secs(60);

#[derive(FromRow)]
struct OutboxEventRow {
    id: Uuid,
    event_type: String,
    payload: Value,
    queue_tier: String,
    attempts: i32,
}

#[derive(FromRow)]
struct StaleOrderRow {
    id: Uuid,
    user_id: Uuid,
    total_amount: i64,
}

fn compute_backoff_secs(attempts: i32, jitter_seed: u64) -> f64 {
    let exp = attempts.clamp(1, 6) as u32;
    let base = 2u64.pow(exp);
    let jitter = jitter_seed % 4;
    (base + jitter) as f64
}

fn dispatch_outbox_event(event: &OutboxEventRow) -> Result<(), &'static str> {
    let should_fail = event
        .payload
        .get("simulate_fail")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    if should_fail {
        return Err("simulated failure");
    }

    tracing::info!(
        event_id = %event.id,
        event_type = %event.event_type,
        queue_tier = %event.queue_tier,
        attempts = event.attempts,
        "Outbox event processed"
    );
    Ok(())
}

async fn claim_outbox_batch(state: &AppState) -> Result<Vec<OutboxEventRow>, sqlx::Error> {
    let mut events = sqlx::query_as::<_, OutboxEventRow>(
        r#"
            WITH claimed AS (
                SELECT id
                FROM outbox_events
                WHERE status = 'PENDING' AND next_retry_at <= NOW()
                ORDER BY CASE WHEN queue_tier = 'critical' THEN 0 ELSE 1 END ASC, created_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox_events o
            SET attempts = o.attempts + 1,
                next_retry_at = NOW() + make_interval(secs => $2)
            FROM claimed
            WHERE o.id = claimed.id
            RETURNING o.id, o.event_type, o.payload, o.queue_tier, o.attempts
        "#,
    )
    .bind(OUTBOX_BATCH_SIZE)
    .bind(OUTBOX_LEASE_SECS)
    .fetch_all(&state.db)
    .await?;

    events.sort_by_key(|e| if e.queue_tier == "critical" { 0 } else { 1 });
    Ok(events)
}

async fn process_outbox_batch(state: &AppState) -> Result<usize, sqlx::Error> {
    let events = claim_outbox_batch(state).await?;
    let count = events.len();

    for event in events {
        match dispatch_outbox_event(&event) {
            Ok(()) => {
                let updated = sqlx::query(
                    r#"
                        UPDATE outbox_events
                        SET status = 'SENT'
                        WHERE id = $1 AND status = 'PENDING' AND attempts = $2
                    "#,
                )
                .bind(event.id)
                .bind(event.attempts)
                .execute(&state.db)
                .await?
                .rows_affected();

                if updated == 0 {
                    tracing::warn!(
                        event_id = %event.id,
                        attempts = event.attempts,
                        "Outbox lease lost before marking SENT"
                    );
                }
            }
            Err(reason) => {
                if event.attempts >= MAX_OUTBOX_ATTEMPTS {
                    let updated = sqlx::query(
                        r#"
                            UPDATE outbox_events
                            SET status = 'DEAD'
                            WHERE id = $1 AND status = 'PENDING' AND attempts = $2
                        "#,
                    )
                    .bind(event.id)
                    .bind(event.attempts)
                    .execute(&state.db)
                    .await?
                    .rows_affected();

                    if updated > 0 {
                        tracing::error!(
                            event_id = %event.id,
                            event_type = %event.event_type,
                            queue_tier = %event.queue_tier,
                            attempts = event.attempts,
                            reason,
                            "Outbox event moved to DEAD (DLQ)"
                        );
                    } else {
                        tracing::warn!(
                            event_id = %event.id,
                            attempts = event.attempts,
                            "Outbox lease lost before marking DEAD"
                        );
                    }
                } else {
                    let jitter_seed = Uuid::new_v4().as_u128() as u64;
                    let backoff_secs = compute_backoff_secs(event.attempts, jitter_seed);
                    let updated = sqlx::query(
                        r#"
                            UPDATE outbox_events
                            SET next_retry_at = NOW() + make_interval(secs => $1)
                            WHERE id = $2 AND status = 'PENDING' AND attempts = $3
                        "#,
                    )
                    .bind(backoff_secs)
                    .bind(event.id)
                    .bind(event.attempts)
                    .execute(&state.db)
                    .await?
                    .rows_affected();

                    if updated > 0 {
                        tracing::warn!(
                            event_id = %event.id,
                            event_type = %event.event_type,
                            attempts = event.attempts,
                            backoff_secs,
                            reason,
                            "Outbox event failed, scheduled retry"
                        );
                    } else {
                        tracing::warn!(
                            event_id = %event.id,
                            attempts = event.attempts,
                            "Outbox lease lost before scheduling retry"
                        );
                    }
                }
            }
        }
    }

    Ok(count)
}

async fn reconcile_stale_orders(state: &AppState) -> Result<usize, sqlx::Error> {
    // 1. Query candidate stale orders without holding locks across HTTP calls.
    let stale_orders = sqlx::query_as::<_, StaleOrderRow>(
        r#"
            SELECT id, user_id, total_amount
            FROM orders
            WHERE status IN ('WAITING_PAYMENT', 'CREATING_PAYMENT')
              AND created_at < NOW() - INTERVAL '10 minutes'
            ORDER BY created_at ASC
            LIMIT 20
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let mut updated_events = Vec::new();
    let mut cleared_idem_keys: Vec<String> = Vec::new();
    let mut restored_any_stock = false;

    for order in stale_orders {
        // 2. Check payment gateway status OUTSIDE any DB transaction.
        let status_url = format!(
            "{}/{}",
            state.payment_gateway_status_url.trim_end_matches('/'),
            order.id
        );
        let gw_status = match state.http.get(&status_url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<MockStatusResponse>().await
            {
                Ok(body) => body.status.to_uppercase(),
                Err(err) => {
                    tracing::warn!(order_id = %order.id, error = %err, "Invalid gateway status JSON, skipping reconciliation");
                    continue;
                }
            },
            Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => "NOT_FOUND".to_string(),
            Ok(resp) => {
                tracing::warn!(order_id = %order.id, status = %resp.status(), "Gateway status returned error, skipping reconciliation");
                continue;
            }
            Err(err) => {
                tracing::warn!(order_id = %order.id, error = %err, "Gateway status unreachable, skipping reconciliation");
                continue;
            }
        };

        // 3. Apply the verified transition in a short atomic DB transaction.
        let mut tx = state.db.begin().await?;
        let locked_status: Option<OrderStatus> = sqlx::query_scalar(
            r#"
                SELECT status
                FROM orders
                WHERE id = $1 AND status IN ('WAITING_PAYMENT', 'CREATING_PAYMENT')
                FOR UPDATE SKIP LOCKED
            "#,
        )
        .bind(order.id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(current_status) = locked_status else {
            tx.rollback().await?;
            continue;
        };

        match gw_status.as_str() {
            "PAID" if current_status.can_transition_to(OrderStatus::Paid) => {
                sqlx::query(
                    r#"
                        UPDATE orders
                        SET status = $1, version = version + 1, updated_at = NOW()
                        WHERE id = $2
                    "#,
                )
                .bind(OrderStatus::Paid)
                .bind(order.id)
                .execute(&mut *tx)
                .await?;

                let outbox_payload = serde_json::json!({
                    "order_id": order.id,
                    "user_id": order.user_id,
                    "total_amount": order.total_amount,
                });
                sqlx::query(
                    r#"
                        INSERT INTO outbox_events (event_type, payload, queue_tier, status)
                        VALUES ('SEND_RECEIPT', $1, 'critical', 'PENDING')
                    "#,
                )
                .bind(&outbox_payload)
                .execute(&mut *tx)
                .await?;

                let reconciled_body = serde_json::json!({
                    "success": true,
                    "message": "Order reconciled as paid",
                    "data": {
                        "id": order.id,
                        "status": OrderStatus::Paid,
                        "total_amount": order.total_amount,
                    }
                });
                let keys =
                    complete_order_idempotency_keys(&mut tx, order.id, &reconciled_body).await?;
                cleared_idem_keys.extend(keys);

                tx.commit().await?;
                updated_events.push((order.id, OrderStatus::Paid));
            }
            "FAILED" | "EXPIRED" | "NOT_FOUND" => {
                let status_enum =
                    if gw_status == "FAILED" || current_status == OrderStatus::CreatingPayment {
                        OrderStatus::Failed
                    } else {
                        OrderStatus::Expired
                    };

                if !current_status.can_transition_to(status_enum) {
                    tx.rollback().await?;
                    continue;
                }

                sqlx::query(
                    r#"
                        UPDATE orders
                        SET status = $1, version = version + 1, updated_at = NOW()
                        WHERE id = $2
                    "#,
                )
                .bind(status_enum)
                .bind(order.id)
                .execute(&mut *tx)
                .await?;

                restore_order_stock(&mut tx, order.id).await?;

                let keys = fail_order_idempotency_keys(&mut tx, order.id).await?;
                cleared_idem_keys.extend(keys);

                tx.commit().await?;
                restored_any_stock = true;
                updated_events.push((order.id, status_enum));
            }
            _ => {
                // Still pending at the gateway -> leave untouched and check again next tick.
                tx.rollback().await?;
            }
        }
    }

    if restored_any_stock {
        invalidate_products(&state.redis).await;
    }

    for key in &cleared_idem_keys {
        clear_redis_idempotency_lock(&state.redis, key).await;
    }

    if !updated_events.is_empty() {
        for (order_id, status) in &updated_events {
            if let Ok(payload) = serde_json::to_string(&serde_json::json!({
                "order_id": order_id,
                "status": status,
            })) {
                publish_order_event(&state.redis, &state.order_events, *order_id, &payload).await;
            }
        }
        tracing::info!(
            count = updated_events.len(),
            "Reconciled stale orders against payment gateway"
        );
    }

    Ok(updated_events.len())
}

async fn cleanup_idempotency_keys(state: &AppState) -> Result<(), sqlx::Error> {
    let orphaned_keys: Vec<String> = sqlx::query_scalar(
        r#"
            UPDATE idempotency_keys
            SET status = $1
            WHERE status = $2
              AND order_id IS NULL
              AND created_at < NOW() - INTERVAL '10 minutes'
            RETURNING key
        "#,
    )
    .bind(IdempotencyStatus::Failed)
    .bind(IdempotencyStatus::Processing)
    .fetch_all(&state.db)
    .await?;

    for key in &orphaned_keys {
        clear_redis_idempotency_lock(&state.redis, key).await;
    }

    let deleted = sqlx::query("DELETE FROM idempotency_keys WHERE expires_at <= NOW()")
        .execute(&state.db)
        .await?
        .rows_affected();

    if !orphaned_keys.is_empty() || deleted > 0 {
        tracing::info!(
            orphaned = orphaned_keys.len(),
            deleted,
            "Cleaned up idempotency keys"
        );
    }

    Ok(())
}

async fn audit_ledger(state: &AppState) -> Result<(), sqlx::Error> {
    let total_sum: i64 =
        sqlx::query_scalar("SELECT COALESCE(SUM(amount), 0)::BIGINT FROM ledger_entries")
            .fetch_one(&state.db)
            .await?;

    let unbalanced_tx: i64 = sqlx::query_scalar(
        r#"
            SELECT COUNT(*)::BIGINT
            FROM (
                SELECT transaction_id
                FROM ledger_entries
                GROUP BY transaction_id
                HAVING SUM(amount) <> 0
            ) t
        "#,
    )
    .fetch_one(&state.db)
    .await?;

    if total_sum != 0 || unbalanced_tx != 0 {
        tracing::error!(
            total_sum,
            unbalanced_tx,
            "Ledger audit FAILED: imbalance detected"
        );
    } else {
        tracing::info!(total_sum, unbalanced_tx, "Ledger audit OK");
    }

    Ok(())
}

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
                if let Err(err) = audit_ledger(&state).await {
                    tracing::error!(error = %err, "Ledger audit error");
                }
            }
        }
    }

    tracing::info!("PayVault worker stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_exponentially_and_caps() {
        assert_eq!(compute_backoff_secs(1, 0), 2.0);
        assert_eq!(compute_backoff_secs(2, 1), 5.0);
        assert_eq!(compute_backoff_secs(3, 3), 11.0);
        assert_eq!(compute_backoff_secs(10, 0), 64.0);
    }
}

use futures_util::stream::{self, StreamExt};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    config::AppState,
    domain::{OutboxStatus, OutboxTier},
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

pub const MAX_OUTBOX_ATTEMPTS: i32 = 5;
pub const OUTBOX_BATCH_SIZE: i64 = 50;
/// Upper bound of batches per drain so a huge backlog still yields to shutdown checks.
pub const OUTBOX_MAX_BATCHES_PER_DRAIN: usize = 20;
pub const OUTBOX_LEASE_SECS: f64 = 30.0;
pub const RECONCILE_BATCH_SIZE: i64 = 32;
pub const RECONCILE_CONCURRENCY: usize = 8;

struct OutboxEventRow {
    id: Uuid,
    event_type: String,
    payload: Value,
    queue_tier: OutboxTier,
    attempts: i32,
}

struct StaleOrderRow {
    id: Uuid,
    user_id: Uuid,
    total_amount: i64,
}

struct AuditStateRow {
    last_entry_id: i64,
    running_sum: i64,
}

struct AuditDeltaRow {
    max_id: i64,
    delta_sum: i64,
}

pub fn compute_backoff_secs(attempts: i32, jitter_seed: u64) -> f64 {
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
        queue_tier = ?event.queue_tier,
        attempts = event.attempts,
        "Outbox event processed"
    );
    Ok(())
}

async fn claim_outbox_batch(state: &AppState) -> Result<Vec<OutboxEventRow>, sqlx::Error> {
    let mut events = sqlx::query_as!(
        OutboxEventRow,
        r#"
            WITH claimed AS (
                SELECT id
                FROM outbox_events
                WHERE status = $3 AND next_retry_at <= NOW()
                ORDER BY CASE WHEN queue_tier = $4 THEN 0 ELSE 1 END ASC, created_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox_events o
            SET attempts = o.attempts + 1,
                next_retry_at = NOW() + make_interval(secs => $2)
            FROM claimed
            WHERE o.id = claimed.id
            RETURNING
                o.id,
                o.event_type,
                o.payload,
                o.queue_tier AS "queue_tier: OutboxTier",
                o.attempts
        "#,
        OUTBOX_BATCH_SIZE,
        OUTBOX_LEASE_SECS,
        OutboxStatus::Pending as OutboxStatus,
        OutboxTier::Critical as OutboxTier,
    )
    .fetch_all(&state.db)
    .await?;

    events.sort_by_key(|e| {
        if e.queue_tier == OutboxTier::Critical {
            0
        } else {
            1
        }
    });
    Ok(events)
}

pub async fn process_outbox_batch(state: &AppState) -> Result<usize, sqlx::Error> {
    let events = claim_outbox_batch(state).await?;
    let count = events.len();

    for event in events {
        match dispatch_outbox_event(&event) {
            Ok(()) => {
                let updated = sqlx::query!(
                    r#"
                        UPDATE outbox_events
                        SET status = $1
                        WHERE id = $2 AND status = $3 AND attempts = $4
                    "#,
                    OutboxStatus::Sent as OutboxStatus,
                    event.id,
                    OutboxStatus::Pending as OutboxStatus,
                    event.attempts,
                )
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
                    let updated = sqlx::query!(
                        r#"
                            UPDATE outbox_events
                            SET status = $1
                            WHERE id = $2 AND status = $3 AND attempts = $4
                        "#,
                        OutboxStatus::Dead as OutboxStatus,
                        event.id,
                        OutboxStatus::Pending as OutboxStatus,
                        event.attempts,
                    )
                    .execute(&state.db)
                    .await?
                    .rows_affected();

                    if updated > 0 {
                        tracing::error!(
                            event_id = %event.id,
                            event_type = %event.event_type,
                            queue_tier = ?event.queue_tier,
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
                    let updated = sqlx::query!(
                        r#"
                            UPDATE outbox_events
                            SET next_retry_at = NOW() + make_interval(secs => $1)
                            WHERE id = $2 AND status = $3 AND attempts = $4
                        "#,
                        backoff_secs,
                        event.id,
                        OutboxStatus::Pending as OutboxStatus,
                        event.attempts,
                    )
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

/// Processes outbox batches back to back until the queue is (momentarily) empty.
///
/// A single batch per poll tick caps throughput at `OUTBOX_BATCH_SIZE` per tick; draining
/// keeps up with bursts while `OUTBOX_MAX_BATCHES_PER_DRAIN` bounds one call's runtime.
pub async fn drain_outbox(state: &AppState) -> Result<usize, sqlx::Error> {
    let mut total = 0;
    for _ in 0..OUTBOX_MAX_BATCHES_PER_DRAIN {
        let processed = process_outbox_batch(state).await?;
        total += processed;
        if (processed as i64) < OUTBOX_BATCH_SIZE {
            break;
        }
    }
    Ok(total)
}

struct ReconcileOutcome {
    event: (Uuid, OrderStatus),
    cleared_keys: Vec<String>,
    restored_stock: bool,
}

async fn reconcile_single_order(
    state: &AppState,
    order: StaleOrderRow,
) -> Result<Option<ReconcileOutcome>, sqlx::Error> {
    let status_url = format!(
        "{}/{}",
        state
            .config
            .payment_gateway_status_url
            .trim_end_matches('/'),
        order.id
    );
    let gw_status = match state.http.get(&status_url).send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<MockStatusResponse>().await {
            Ok(body) => body.status.to_uppercase(),
            Err(err) => {
                tracing::warn!(order_id = %order.id, error = %err, "Invalid gateway status JSON, skipping reconciliation");
                return Ok(None);
            }
        },
        Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => "NOT_FOUND".to_string(),
        Ok(resp) => {
            tracing::warn!(order_id = %order.id, status = %resp.status(), "Gateway status returned error, skipping reconciliation");
            return Ok(None);
        }
        Err(err) => {
            tracing::warn!(order_id = %order.id, error = %err, "Gateway status unreachable, skipping reconciliation");
            return Ok(None);
        }
    };

    let mut tx = state.db.begin().await?;
    let locked_status = sqlx::query_scalar!(
        r#"
            SELECT status AS "status: OrderStatus"
            FROM orders
            WHERE id = $1 AND status IN ($2, $3)
            FOR UPDATE SKIP LOCKED
        "#,
        order.id,
        OrderStatus::WaitingPayment as OrderStatus,
        OrderStatus::CreatingPayment as OrderStatus,
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(current_status) = locked_status else {
        tx.rollback().await?;
        return Ok(None);
    };

    match gw_status.as_str() {
        "PAID" if current_status.can_transition_to(OrderStatus::Paid) => {
            sqlx::query!(
                r#"
                    UPDATE orders
                    SET status = $1, version = version + 1, updated_at = NOW()
                    WHERE id = $2
                "#,
                OrderStatus::Paid as OrderStatus,
                order.id,
            )
            .execute(&mut *tx)
            .await?;

            let outbox_payload = serde_json::json!({
                "order_id": order.id,
                "user_id": order.user_id,
                "total_amount": order.total_amount,
            });
            sqlx::query!(
                r#"
                    INSERT INTO outbox_events (event_type, payload, queue_tier, status)
                    VALUES ('SEND_RECEIPT', $1, $2, $3)
                "#,
                &outbox_payload,
                OutboxTier::Critical as OutboxTier,
                OutboxStatus::Pending as OutboxStatus,
            )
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
            let keys = complete_order_idempotency_keys(&mut tx, order.id, &reconciled_body).await?;
            tx.commit().await?;

            Ok(Some(ReconcileOutcome {
                event: (order.id, OrderStatus::Paid),
                cleared_keys: keys,
                restored_stock: false,
            }))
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
                return Ok(None);
            }

            sqlx::query!(
                r#"
                    UPDATE orders
                    SET status = $1, version = version + 1, updated_at = NOW()
                    WHERE id = $2
                "#,
                status_enum as OrderStatus,
                order.id,
            )
            .execute(&mut *tx)
            .await?;

            restore_order_stock(&mut tx, order.id).await?;
            let keys = fail_order_idempotency_keys(&mut tx, order.id).await?;
            tx.commit().await?;

            Ok(Some(ReconcileOutcome {
                event: (order.id, status_enum),
                cleared_keys: keys,
                restored_stock: true,
            }))
        }
        _ => {
            tx.rollback().await?;
            Ok(None)
        }
    }
}

pub async fn reconcile_stale_orders(state: &AppState) -> Result<usize, sqlx::Error> {
    let mut seen_ids: Vec<Uuid> = Vec::new();
    let mut updated_events = Vec::new();
    let mut cleared_idem_keys = Vec::new();
    let mut restored_any_stock = false;

    loop {
        let stale_orders = sqlx::query_as!(
            StaleOrderRow,
            r#"
                SELECT id, user_id, total_amount
                FROM orders
                WHERE status IN ($1, $2)
                  AND created_at < NOW() - INTERVAL '10 minutes'
                  AND NOT (id = ANY($3))
                ORDER BY created_at ASC
                LIMIT $4
            "#,
            OrderStatus::WaitingPayment as OrderStatus,
            OrderStatus::CreatingPayment as OrderStatus,
            &seen_ids,
            RECONCILE_BATCH_SIZE,
        )
        .fetch_all(&state.db)
        .await?;

        if stale_orders.is_empty() {
            break;
        }

        seen_ids.extend(stale_orders.iter().map(|o| o.id));

        let outcomes = stream::iter(stale_orders)
            .map(|order| reconcile_single_order(state, order))
            .buffer_unordered(RECONCILE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        for result in outcomes {
            match result {
                Ok(Some(outcome)) => {
                    updated_events.push(outcome.event);
                    cleared_idem_keys.extend(outcome.cleared_keys);
                    restored_any_stock |= outcome.restored_stock;
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to reconcile stale order");
                }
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

pub async fn cleanup_idempotency_keys(state: &AppState) -> Result<(), sqlx::Error> {
    let orphaned_keys = sqlx::query_scalar!(
        r#"
            UPDATE idempotency_keys
            SET status = $1
            WHERE status = $2
              AND order_id IS NULL
              AND created_at < NOW() - INTERVAL '10 minutes'
            RETURNING key
        "#,
        IdempotencyStatus::Failed as IdempotencyStatus,
        IdempotencyStatus::Processing as IdempotencyStatus,
    )
    .fetch_all(&state.db)
    .await?;

    for key in &orphaned_keys {
        clear_redis_idempotency_lock(&state.redis, key).await;
    }

    let deleted = sqlx::query!("DELETE FROM idempotency_keys WHERE expires_at <= NOW()")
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

pub async fn cleanup_sent_outbox_events(state: &AppState) -> Result<u64, sqlx::Error> {
    let deleted = sqlx::query!(
        r#"
            DELETE FROM outbox_events
            WHERE status = $1
              AND created_at < NOW() - INTERVAL '7 days'
        "#,
        OutboxStatus::Sent as OutboxStatus,
    )
    .execute(&state.db)
    .await?
    .rows_affected();

    if deleted > 0 {
        tracing::info!(deleted, "Cleaned up old SENT outbox events");
    }

    Ok(deleted)
}

pub async fn audit_ledger(state: &AppState) -> Result<(), sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let checkpoint = sqlx::query_as!(
        AuditStateRow,
        r#"
            SELECT last_entry_id, running_sum
            FROM ledger_audit_state
            WHERE id = 1
            FOR UPDATE
        "#,
    )
    .fetch_one(&mut *tx)
    .await?;

    let delta = sqlx::query_as!(
        AuditDeltaRow,
        r#"
            SELECT
                COALESCE(MAX(id), $1)::BIGINT AS "max_id!",
                COALESCE(SUM(amount), 0)::BIGINT AS "delta_sum!"
            FROM ledger_entries
            WHERE id > $1
              AND created_at < NOW() - INTERVAL '5 seconds'
        "#,
        checkpoint.last_entry_id,
    )
    .fetch_one(&mut *tx)
    .await?;

    if delta.max_id == checkpoint.last_entry_id {
        tx.commit().await?;
        tracing::info!(
            last_entry_id = checkpoint.last_entry_id,
            running_sum = checkpoint.running_sum,
            "Ledger audit OK (no new entries)"
        );
        return Ok(());
    }

    let unbalanced_tx = sqlx::query_scalar!(
        r#"
            SELECT COUNT(*)::BIGINT AS "count!"
            FROM (
                SELECT transaction_id
                FROM ledger_entries
                WHERE transaction_id IN (
                    SELECT DISTINCT transaction_id
                    FROM ledger_entries
                    WHERE id > $1 AND id <= $2
                )
                GROUP BY transaction_id
                HAVING SUM(amount) <> 0
            ) t
        "#,
        checkpoint.last_entry_id,
        delta.max_id,
    )
    .fetch_one(&mut *tx)
    .await?;

    let new_sum = checkpoint.running_sum.saturating_add(delta.delta_sum);

    sqlx::query!(
        r#"
            UPDATE ledger_audit_state
            SET last_entry_id = $1,
                running_sum = $2,
                updated_at = NOW()
            WHERE id = 1
        "#,
        delta.max_id,
        new_sum,
    )
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    if new_sum != 0 || unbalanced_tx != 0 {
        tracing::error!(
            last_entry_id = delta.max_id,
            running_sum = new_sum,
            unbalanced_tx,
            "Ledger audit FAILED: imbalance detected"
        );
    } else {
        tracing::info!(
            last_entry_id = delta.max_id,
            running_sum = new_sum,
            unbalanced_tx,
            "Ledger audit OK"
        );
    }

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

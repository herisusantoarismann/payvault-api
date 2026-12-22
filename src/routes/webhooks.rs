use axum::{body::Bytes, extract::State, http::HeaderMap, Json};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    infra::{
        cache::invalidate_products,
        hmac::verify_hmac_sha256,
        idempotency::{
            clear_redis_idempotency_lock, complete_order_idempotency_keys,
            fail_order_idempotency_keys,
        },
        order_events::publish_order_event,
    },
    response::{ApiResponse, ErrorResponse, MessageResponse},
    routes::orders::{restore_order_stock, OrderStatus},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PaymentWebhookEvent {
    Paid,
    Failed,
    Expired,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct PaymentWebhookPayload {
    pub order_id: Uuid,
    pub event: PaymentWebhookEvent,
    pub amount: i64,
}

#[derive(Serialize)]
struct OrderStatusEvent {
    order_id: Uuid,
    status: OrderStatus,
}

#[derive(FromRow)]
struct OrderWebhookRow {
    id: Uuid,
    user_id: Uuid,
    status: OrderStatus,
    total_amount: i64,
}

#[utoipa::path(
    post,
    path = "/api/webhooks/payment",
    tag = "Webhooks",
    params(
        ("X-Signature" = String, Header, description = "Hex-encoded HMAC-SHA256 signature of the raw JSON request body")
    ),
    request_body = PaymentWebhookPayload,
    responses(
        (status = 200, description = "Webhook processed or already handled idempotently", body = MessageResponse),
        (status = 400, description = "Invalid JSON payload or payment amount mismatch", body = ErrorResponse),
        (status = 401, description = "Missing or invalid X-Signature header", body = ErrorResponse),
        (status = 404, description = "Order not found", body = ErrorResponse),
        (status = 409, description = "Order cannot transition from its current status", body = ErrorResponse),
    )
)]
pub async fn payment_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> AppResult<Json<MessageResponse>> {
    let signature = headers
        .get("x-signature")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::Unauthorized("Missing X-Signature header".into()))?;

    if !verify_hmac_sha256(state.webhook_hmac_secret.as_bytes(), &body, signature) {
        return Err(AppError::Unauthorized("Invalid webhook signature".into()));
    }

    let payload: PaymentWebhookPayload = serde_json::from_slice(&body)
        .map_err(|_| AppError::BadRequest("Invalid webhook JSON payload".into()))?;

    let mut tx = state.db.begin().await?;

    let order = sqlx::query_as::<_, OrderWebhookRow>(
        r#"
            SELECT id, user_id, status, total_amount
            FROM orders
            WHERE id = $1
            FOR UPDATE
        "#,
    )
    .bind(payload.order_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Order not found".into()))?;

    if order.status == OrderStatus::Paid {
        return Ok(ApiResponse::ok_message("Already processed"));
    }

    if !matches!(
        order.status,
        OrderStatus::WaitingPayment | OrderStatus::CreatingPayment
    ) {
        return Err(AppError::Conflict(
            "Order cannot transition from its current status".into(),
        ));
    }

    // A checkout whose gateway call was ambiguous leaves its idempotency key PROCESSING.
    // Resolve it here too, otherwise retries with that key would get 409 until it expires.
    let (next_status, restored_stock, resolved_keys) = match payload.event {
        PaymentWebhookEvent::Paid => {
            if payload.amount != order.total_amount {
                return Err(AppError::BadRequest("Payment amount mismatch".into()));
            }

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

            let replay_body = serde_json::json!({
                "success": true,
                "message": "Order paid",
                "data": {
                    "id": order.id,
                    "status": OrderStatus::Paid,
                    "total_amount": order.total_amount,
                }
            });
            let keys = complete_order_idempotency_keys(&mut tx, order.id, &replay_body).await?;

            (OrderStatus::Paid, false, keys)
        }
        event @ (PaymentWebhookEvent::Failed | PaymentWebhookEvent::Expired) => {
            let status_enum = if event == PaymentWebhookEvent::Failed {
                OrderStatus::Failed
            } else {
                OrderStatus::Expired
            };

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
            (status_enum, true, keys)
        }
    };

    tx.commit().await?;

    for key in &resolved_keys {
        clear_redis_idempotency_lock(&state.redis, key).await;
    }

    if restored_stock {
        invalidate_products(&state.redis).await;
    }

    if let Ok(event_json) = serde_json::to_string(&OrderStatusEvent {
        order_id: order.id,
        status: next_status,
    }) {
        publish_order_event(&state.redis, &state.order_events, order.id, &event_json).await;
    }

    Ok(ApiResponse::ok_message("Webhook processed"))
}

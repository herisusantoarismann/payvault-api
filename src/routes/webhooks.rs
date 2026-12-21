use std::time::Duration;

use axum::{body::Bytes, extract::State, http::HeaderMap, Json};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    infra::{cache::invalidate_products, hmac::verify_hmac_sha256},
    response::{ApiResponse, ErrorResponse, MessageResponse},
    routes::orders::OrderStatus,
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

#[derive(FromRow)]
struct WebhookOrderItemRow {
    product_id: i32,
    qty: i32,
}

pub fn order_event_channel(order_id: Uuid) -> String {
    format!("order:events:{order_id}")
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

    if order.status != OrderStatus::WaitingPayment {
        return Err(AppError::Conflict(
            "Order cannot transition from its current status".into(),
        ));
    }

    let (next_status, restored_stock) = match payload.event {
        PaymentWebhookEvent::Paid => {
            if payload.amount != order.total_amount {
                return Err(AppError::BadRequest("Payment amount mismatch".into()));
            }

            sqlx::query(
                r#"
                    UPDATE orders
                    SET status = 'PAID', version = version + 1, updated_at = NOW()
                    WHERE id = $1
                "#,
            )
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

            (OrderStatus::Paid, false)
        }
        PaymentWebhookEvent::Failed | PaymentWebhookEvent::Expired => {
            let status_str = match payload.event {
                PaymentWebhookEvent::Failed => "FAILED",
                PaymentWebhookEvent::Expired => "EXPIRED",
                PaymentWebhookEvent::Paid => unreachable!(),
            };
            let status_enum = match payload.event {
                PaymentWebhookEvent::Failed => OrderStatus::Failed,
                PaymentWebhookEvent::Expired => OrderStatus::Expired,
                PaymentWebhookEvent::Paid => unreachable!(),
            };

            let items = sqlx::query_as::<_, WebhookOrderItemRow>(
                r#"
                    SELECT product_id, qty
                    FROM order_items
                    WHERE order_id = $1
                    ORDER BY product_id ASC
                "#,
            )
            .bind(order.id)
            .fetch_all(&mut *tx)
            .await?;

            sqlx::query(
                r#"
                    UPDATE orders
                    SET status = $1, version = version + 1, updated_at = NOW()
                    WHERE id = $2
                "#,
            )
            .bind(status_str)
            .bind(order.id)
            .execute(&mut *tx)
            .await?;

            for item in items {
                sqlx::query(
                    r#"
                        UPDATE products
                        SET stock = stock + $1, version = version + 1, updated_at = NOW()
                        WHERE id = $2
                    "#,
                )
                .bind(item.qty)
                .bind(item.product_id)
                .execute(&mut *tx)
                .await?;
            }

            (status_enum, true)
        }
    };

    tx.commit().await?;

    if restored_stock {
        invalidate_products(&state.redis).await;
    }

    if let Ok(event_json) = serde_json::to_string(&OrderStatusEvent {
        order_id: order.id,
        status: next_status,
    }) {
        let mut redis_conn = state.redis.clone();
        let channel = order_event_channel(order.id);
        match tokio::time::timeout(
            Duration::from_millis(250),
            redis_conn.publish::<_, _, ()>(&channel, &event_json),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::warn!(error = %err, order_id = %order.id, "Failed to publish order status event");
            }
            Err(_) => {
                tracing::warn!(order_id = %order.id, "Timed out publishing order status event");
            }
        }
    }

    Ok(ApiResponse::ok_message("Webhook processed"))
}

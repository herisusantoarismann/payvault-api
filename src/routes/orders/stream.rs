use std::{convert::Infallible, time::Duration};

use axum::{
    extract::{Path, State},
    response::sse::{Event, KeepAlive, Sse},
};
use futures_util::{stream, Stream, StreamExt};
use serde::Serialize;
use sqlx::FromRow;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    response::ErrorResponse,
    routes::webhooks::order_event_channel,
};

use super::OrderStatus;

#[derive(FromRow)]
struct OrderStreamRow {
    id: Uuid,
    status: OrderStatus,
}

#[derive(Serialize)]
struct OrderStatusPayload {
    order_id: Uuid,
    status: OrderStatus,
}

fn is_terminal_status(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Paid | OrderStatus::Failed | OrderStatus::Cancelled | OrderStatus::Expired
    )
}

fn serialize_event(order_id: Uuid, status: OrderStatus) -> Option<String> {
    serde_json::to_string(&OrderStatusPayload { order_id, status }).ok()
}

#[utoipa::path(
    get,
    path = "/api/orders/{id}/stream",
    tag = "Orders",
    params(
        ("id" = Uuid, Path, description = "Order ID to stream status updates for")
    ),
    responses(
        (status = 200, description = "SSE stream emitting order_status events"),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Order not found", body = ErrorResponse),
    )
)]
pub async fn stream_order_status(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(order_id): Path<Uuid>,
) -> AppResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    let order = sqlx::query_as::<_, OrderStreamRow>(
        r#"
            SELECT id, status
            FROM orders
            WHERE id = $1 AND user_id = $2
        "#,
    )
    .bind(order_id)
    .bind(auth.user_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Order not found".into()))?;

    let (tx, rx) = mpsc::channel::<String>(16);

    tokio::spawn(async move {
        if let Some(initial) = serialize_event(order.id, order.status) {
            if tx.send(initial).await.is_err() {
                return;
            }
        }

        if is_terminal_status(order.status) {
            return;
        }

        let client = match redis::Client::open(state.redis_url.as_str()) {
            Ok(c) => c,
            Err(err) => {
                tracing::warn!(error = %err, order_id = %order.id, "Failed to open Redis client for SSE");
                return;
            }
        };

        let mut pubsub = match tokio::time::timeout(
            Duration::from_secs(2),
            client.get_async_pubsub(),
        )
        .await
        {
            Ok(Ok(ps)) => ps,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, order_id = %order.id, "Failed to open Redis Pub/Sub for SSE");
                return;
            }
            Err(_) => {
                tracing::warn!(order_id = %order.id, "Timed out opening Redis Pub/Sub for SSE");
                return;
            }
        };

        let channel = order_event_channel(order.id);
        if let Err(err) = pubsub.subscribe(&channel).await {
            tracing::warn!(error = %err, channel = %channel, "Failed to subscribe to Redis channel for SSE");
            return;
        }

        if let Ok(Some(latest)) = sqlx::query_as::<_, OrderStreamRow>(
            r#"
                SELECT id, status
                FROM orders
                WHERE id = $1 AND user_id = $2
            "#,
        )
        .bind(order.id)
        .bind(auth.user_id)
        .fetch_optional(&state.db)
        .await
        {
            if latest.status != order.status {
                if let Some(payload) = serialize_event(latest.id, latest.status) {
                    if tx.send(payload).await.is_err() {
                        return;
                    }
                }
                if is_terminal_status(latest.status) {
                    return;
                }
            }
        }

        let mut msg_stream = pubsub.on_message();
        loop {
            tokio::select! {
                _ = tx.closed() => break,
                maybe_msg = msg_stream.next() => {
                    let Some(msg) = maybe_msg else {
                        break;
                    };
                    let Ok(payload) = msg.get_payload::<String>() else {
                        continue;
                    };
                    let should_close = serde_json::from_str::<serde_json::Value>(&payload)
                        .ok()
                        .and_then(|v| v.get("status").and_then(|s| s.as_str()).map(str::to_string))
                        .is_some_and(|s| matches!(s.as_str(), "PAID" | "FAILED" | "CANCELLED" | "EXPIRED"));
                    if tx.send(payload).await.is_err() || should_close {
                        break;
                    }
                }
            }
        }
    });

    let event_stream = stream::unfold(rx, |mut rx| async move {
        let payload = rx.recv().await?;
        let event = Event::default().event("order_status").data(payload);
        Some((Ok(event), rx))
    });

    Ok(Sse::new(event_stream).keep_alive(KeepAlive::default()))
}

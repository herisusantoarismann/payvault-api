use std::{convert::Infallible, sync::atomic::Ordering, time::Duration};

use axum::{
    extract::{Path, State},
    response::sse::{Event, KeepAlive, Sse},
};
use futures_util::{stream, Stream};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast::error::RecvError, mpsc};
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    response::ErrorResponse,
};

use super::OrderStatus;

/// Matches the access-token TTL: a stream never outlives the session that opened it by much.
const SSE_MAX_LIFETIME: Duration = Duration::from_secs(15 * 60);
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(500);

struct OrderStreamRow {
    id: Uuid,
    status: OrderStatus,
}

#[derive(Serialize, Deserialize)]
struct OrderStatusPayload {
    order_id: Uuid,
    status: OrderStatus,
}

fn serialize_event(order_id: Uuid, status: OrderStatus) -> Option<String> {
    serde_json::to_string(&OrderStatusPayload { order_id, status }).ok()
}

fn is_terminal_payload(payload: &str) -> bool {
    serde_json::from_str::<OrderStatusPayload>(payload)
        .map(|p| p.status.is_terminal())
        .unwrap_or(false)
}

enum StreamStep {
    Continue,
    Close,
}

/// Reads the order's current status and forwards it if it differs from `last_status`.
async fn send_if_changed(
    state: &AppState,
    tx: &mpsc::Sender<String>,
    order_id: Uuid,
    user_id: Uuid,
    last_status: &mut OrderStatus,
) -> StreamStep {
    let latest = sqlx::query_as!(
        OrderStreamRow,
        r#"
            SELECT id, status AS "status: OrderStatus"
            FROM orders
            WHERE id = $1 AND user_id = $2
        "#,
        order_id,
        user_id,
    )
    .fetch_optional(&state.db)
    .await;

    let Ok(Some(latest)) = latest else {
        return StreamStep::Continue;
    };
    if latest.status == *last_status {
        return StreamStep::Continue;
    }

    *last_status = latest.status;
    if let Some(payload) = serialize_event(latest.id, latest.status) {
        if tx.send(payload).await.is_err() {
            return StreamStep::Close;
        }
    }
    if latest.status.is_terminal() {
        StreamStep::Close
    } else {
        StreamStep::Continue
    }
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
    let order = sqlx::query_as!(
        OrderStreamRow,
        r#"
            SELECT id, status AS "status: OrderStatus"
            FROM orders
            WHERE id = $1 AND user_id = $2
        "#,
        order_id,
        auth.user_id,
    )
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Order not found".into()))?;

    let mut broadcast_rx = state.order_events.subscribe(order.id);
    let (tx, rx) = mpsc::channel::<String>(16);

    tokio::spawn(async move {
        if let Some(initial) = serialize_event(order.id, order.status) {
            if tx.send(initial).await.is_err() {
                return;
            }
        }

        if order.status.is_terminal() {
            return;
        }

        // Re-read after subscribing so a transition that happened in between is not missed.
        let mut last_status = order.status;
        match send_if_changed(&state, &tx, order.id, auth.user_id, &mut last_status).await {
            StreamStep::Continue => {}
            StreamStep::Close => return,
        }

        // Auth is only checked on connect, so cap the stream's lifetime; EventSource clients
        // reconnect automatically and re-authenticate.
        let deadline = tokio::time::Instant::now() + SSE_MAX_LIFETIME;
        let mut shutdown_check = tokio::time::interval(SHUTDOWN_POLL_INTERVAL);

        loop {
            tokio::select! {
                _ = tx.closed() => break,
                _ = tokio::time::sleep_until(deadline) => break,
                // Graceful shutdown waits for open connections, so end long-lived streams
                // instead of holding the server open until it is killed.
                _ = shutdown_check.tick() => {
                    if state.is_shutting_down.load(Ordering::Relaxed) {
                        break;
                    }
                }
                msg = broadcast_rx.recv() => {
                    match msg {
                        Ok(payload) => {
                            let should_close = is_terminal_payload(&payload);
                            if tx.send(payload).await.is_err() || should_close {
                                break;
                            }
                        }
                        // We dropped events; the DB is the source of truth, so re-read it.
                        Err(RecvError::Lagged(_)) => {
                            match send_if_changed(&state, &tx, order.id, auth.user_id, &mut last_status).await {
                                StreamStep::Continue => {}
                                StreamStep::Close => break,
                            }
                        }
                        Err(RecvError::Closed) => break,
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

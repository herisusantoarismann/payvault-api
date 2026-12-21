use axum::{
    extract::{Path, State},
    http::{header, HeaderMap},
    Json,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    infra::cache::invalidate_products,
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
};

use super::OrderStatus;

#[derive(Serialize, ToSchema, FromRow)]
pub struct CancelOrderResponse {
    pub id: Uuid,
    pub status: OrderStatus,

    #[schema(example = 3)]
    pub version: i32,

    pub updated_at: DateTime<Utc>,
}

#[derive(FromRow)]
struct OrderForCancelRow {
    id: Uuid,
    status: OrderStatus,
    version: i32,
}

#[derive(FromRow)]
struct CancelOrderItemRow {
    product_id: i32,
    qty: i32,
}

fn extract_if_match_version(headers: &HeaderMap) -> AppResult<i32> {
    let raw = headers
        .get(header::IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().trim_matches('"'))
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("Missing or invalid If-Match header".into()))?;

    let version = raw
        .parse::<i32>()
        .map_err(|_| AppError::BadRequest("Missing or invalid If-Match header".into()))?;

    if version <= 0 {
        return Err(AppError::BadRequest(
            "Missing or invalid If-Match header".into(),
        ));
    }

    Ok(version)
}

/// Cancels an order in `WAITING_PAYMENT` status using optimistic locking (`If-Match`) and restores stock.
#[utoipa::path(
    post,
    path = "/api/orders/{id}/cancel",
    tag = "Orders",
    params(
        ("id" = Uuid, Path, description = "Order ID to cancel"),
        ("If-Match" = String, Header, description = "Current order version for optimistic locking (e.g. \"2\" or 2)")
    ),
    responses(
        (status = 200, description = "Order cancelled and product stock restored", body = ApiResponse<CancelOrderResponse>),
        (status = 400, description = "Missing or invalid If-Match header", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Order not found", body = ErrorResponse),
        (status = 409, description = "Order cannot be cancelled in its current status", body = ErrorResponse),
        (status = 412, description = "Order version mismatch (If-Match failed)", body = ErrorResponse),
    )
)]
pub async fn cancel_order(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(order_id): Path<Uuid>,
    headers: HeaderMap,
) -> AppResult<Json<ApiResponse<CancelOrderResponse>>> {
    let expected_version = extract_if_match_version(&headers)?;

    let mut tx = state.db.begin().await?;

    let order = sqlx::query_as::<_, OrderForCancelRow>(
        r#"
            SELECT id, status, version
            FROM orders
            WHERE id = $1 AND user_id = $2
            FOR UPDATE
        "#,
    )
    .bind(order_id)
    .bind(auth.user_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Order not found".into()))?;

    if order.status != OrderStatus::WaitingPayment {
        return Err(AppError::Conflict(
            "Order cannot be cancelled in its current status".into(),
        ));
    }

    if order.version != expected_version {
        return Err(AppError::PreconditionFailed(
            "Order version mismatch, please refresh and try again".into(),
        ));
    }

    let items = sqlx::query_as::<_, CancelOrderItemRow>(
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

    let cancelled = sqlx::query_as::<_, CancelOrderResponse>(
        r#"
            UPDATE orders
            SET status = 'CANCELLED', version = version + 1, updated_at = NOW()
            WHERE id = $1 AND status = 'WAITING_PAYMENT' AND version = $2
            RETURNING id, status, version, updated_at
        "#,
    )
    .bind(order.id)
    .bind(expected_version)
    .fetch_one(&mut *tx)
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

    tx.commit().await?;
    invalidate_products(&state.redis).await;

    Ok(ApiResponse::ok(cancelled))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn extract_if_match_accepts_quoted_and_unquoted_positive_versions() {
        let mut quoted = HeaderMap::new();
        quoted.insert(header::IF_MATCH, HeaderValue::from_static("\"2\""));
        assert_eq!(extract_if_match_version(&quoted).unwrap(), 2);

        let mut plain = HeaderMap::new();
        plain.insert(header::IF_MATCH, HeaderValue::from_static("5"));
        assert_eq!(extract_if_match_version(&plain).unwrap(), 5);
    }

    #[test]
    fn extract_if_match_rejects_missing_zero_or_invalid_values() {
        assert!(matches!(
            extract_if_match_version(&HeaderMap::new()),
            Err(AppError::BadRequest(_))
        ));

        for invalid in ["", "0", "-1", "abc", "W/\"2\""] {
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_MATCH, HeaderValue::from_str(invalid).unwrap());
            assert!(matches!(
                extract_if_match_version(&headers),
                Err(AppError::BadRequest(_))
            ));
        }
    }
}

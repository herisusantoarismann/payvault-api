use std::collections::HashMap;

use axum::{
    extract::{Query, State},
    Json,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::{
    config::AppState,
    error::AppResult,
    infra::cursor::{decode_cursor, encode_cursor},
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
};

use super::OrderStatus;

struct OrderRow {
    id: Uuid,
    status: OrderStatus,
    total_amount: i64,
    payment_url: Option<String>,
    version: i32,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

struct OrderItemRow {
    order_id: Uuid,
    product_id: i32,
    product_name: String,
    qty: i32,
    unit_price: i64,
}

#[derive(serde::Deserialize, IntoParams)]
pub struct OrderListQuery {
    #[param(
        example = "MjAyNi0xMi0xN1QwODowMDowMFp8MTExMTExMTEtMTExMS0xMTExLTExMTEtMTExMTExMTExMTEx"
    )]
    pub cursor: Option<String>,

    #[param(example = "2026-12-17T08:00:00Z")]
    pub snapshot_at: Option<DateTime<Utc>>,

    #[param(example = "2026-12-17T00:00:00Z")]
    pub from: Option<DateTime<Utc>>,

    #[param(example = "2026-12-18T00:00:00Z")]
    pub to: Option<DateTime<Utc>>,

    #[param(example = 20, minimum = 1, maximum = 100)]
    pub limit: Option<i64>,
}

#[derive(Serialize, ToSchema)]
pub struct OrderItemDetail {
    #[schema(example = 17)]
    pub product_id: i32,

    #[schema(example = "Laptop Pro #1")]
    pub product_name: String,

    #[schema(example = 2)]
    pub qty: i32,

    #[schema(example = 300000)]
    pub unit_price: i64,

    #[schema(example = 600000)]
    pub subtotal_idr: i64,
}

#[derive(Serialize, ToSchema)]
pub struct OrderListItem {
    pub id: Uuid,
    pub status: OrderStatus,

    #[schema(example = 600000)]
    pub total_amount: i64,

    #[schema(example = "https://mock-pay.payvault.local/pay/11111111-1111-1111-1111-111111111111")]
    pub payment_url: Option<String>,

    #[schema(example = 2)]
    pub version: i32,

    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub items: Vec<OrderItemDetail>,
}

#[derive(Serialize, ToSchema)]
pub struct OrderListResponse {
    pub items: Vec<OrderListItem>,
    pub next_cursor: Option<String>,
    pub snapshot_at: DateTime<Utc>,
}

/// Lists the authenticated user's orders with cursor pagination and SARGable date filters.
#[utoipa::path(
    get,
    path = "/api/orders",
    tag = "Orders",
    params(OrderListQuery),
    responses(
        (status = 200, description = "Paginated list of user orders", body = ApiResponse<OrderListResponse>),
        (status = 400, description = "Invalid query parameter or cursor format", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn list_orders(
    State(state): State<AppState>,
    auth: AuthUser,
    Query(params): Query<OrderListQuery>,
) -> AppResult<Json<ApiResponse<OrderListResponse>>> {
    let limit = params.limit.unwrap_or(20).clamp(1, 100);
    let snapshot_at = params.snapshot_at.unwrap_or_else(Utc::now);

    let (cursor_ts, cursor_id) = match params
        .cursor
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            let (ts, id) = decode_cursor::<Uuid>(raw)?;
            (Some(ts), Some(id))
        }
        None => (None, None),
    };

    let mut order_list = sqlx::query_as!(
        OrderRow,
        r#"
            SELECT
                id,
                status AS "status: OrderStatus",
                total_amount,
                payment_url,
                version,
                created_at,
                updated_at
            FROM orders
            WHERE user_id = $1
                AND created_at <= $2
                AND ($3::timestamptz IS NULL OR created_at >= $3)
                AND ($4::timestamptz IS NULL OR created_at < $4)
                AND ($5::timestamptz IS NULL OR (created_at, id) < ($5, $6))
            ORDER BY created_at DESC, id DESC
            LIMIT $7
        "#,
        auth.user_id,
        snapshot_at,
        params.from,
        params.to,
        cursor_ts,
        cursor_id,
        limit + 1,
    )
    .fetch_all(&state.db)
    .await?;

    let has_more = order_list.len() > limit as usize;
    if has_more {
        order_list.truncate(limit as usize);
    }

    let next_cursor = if has_more {
        order_list.last().map(|o| encode_cursor(o.created_at, o.id))
    } else {
        None
    };

    if order_list.is_empty() {
        return Ok(ApiResponse::ok(OrderListResponse {
            items: Vec::new(),
            next_cursor,
            snapshot_at,
        }));
    }

    let order_ids: Vec<Uuid> = order_list.iter().map(|o| o.id).collect();
    let item_rows = sqlx::query_as!(
        OrderItemRow,
        r#"
            SELECT
                oi.order_id,
                oi.product_id,
                p.name AS product_name,
                oi.qty,
                oi.unit_price
            FROM order_items oi
            JOIN products p ON p.id = oi.product_id
            WHERE oi.order_id = ANY($1)
            ORDER BY oi.order_id, oi.product_id ASC
        "#,
        &order_ids,
    )
    .fetch_all(&state.db)
    .await?;

    let mut items_by_order: HashMap<Uuid, Vec<OrderItemDetail>> = HashMap::new();
    for row in item_rows {
        items_by_order
            .entry(row.order_id)
            .or_default()
            .push(OrderItemDetail {
                product_id: row.product_id,
                product_name: row.product_name,
                qty: row.qty,
                unit_price: row.unit_price,
                subtotal_idr: (row.qty as i64).saturating_mul(row.unit_price),
            });
    }

    let items = order_list
        .into_iter()
        .map(|order| OrderListItem {
            id: order.id,
            status: order.status,
            total_amount: order.total_amount,
            payment_url: order.payment_url,
            version: order.version,
            created_at: order.created_at,
            updated_at: order.updated_at,
            items: items_by_order.remove(&order.id).unwrap_or_default(),
        })
        .collect();

    Ok(ApiResponse::ok(OrderListResponse {
        items,
        next_cursor,
        snapshot_at,
    }))
}

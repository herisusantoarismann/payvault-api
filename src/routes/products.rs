use crate::{
    config::AppState,
    error::AppResult,
    infra::cache::{compute_etag, get_or_load},
    response::{ApiResponse, ErrorResponse},
};
use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sqlx::prelude::FromRow;
use utoipa::{IntoParams, ToSchema};

#[derive(Deserialize, IntoParams)]
pub struct ProductQuery {
    /// Optional search keyword (case-insensitive trigram match).
    #[param(example = "lap")]
    pub q: Option<String>,

    /// Last product ID from the previous page (default `0`).
    #[param(example = 0)]
    pub cursor: Option<i32>,

    /// Page size for infinite scrolling (default `20`, automatically clamped between `1` and `100`; values above `100` return at most `100` items).
    #[param(example = 20, minimum = 1, maximum = 100)]
    pub limit: Option<i64>,
}

#[derive(Serialize, Deserialize, ToSchema, FromRow)]
pub struct ProductItem {
    pub id: i32,

    #[schema(example = "Laptop Pro #1")]
    pub name: String,

    #[schema(example = 300000)]
    pub price_idr: i64,

    #[schema(example = 6)]
    pub stock: i32,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct ProductListResponse {
    pub items: Vec<ProductItem>,

    /// Pass this value as `?cursor=` to fetch the next page (`null` if no more items).
    #[schema(example = 20)]
    pub next_cursor: Option<i32>,
}

/// List products with trigram search and cursor pagination (infinite scroll).
///
/// Supports optional `?q=` search (`pg_trgm`) and `ETag` / `If-None-Match` (`304 Not Modified`).
/// Page size `limit` defaults to `20` and is capped at a maximum of `100` items per request.
#[utoipa::path(
    get,
    path = "/api/products",
    tag = "Products",
    params(
        ProductQuery,
        ("If-None-Match" = Option<String>, Header, description = "ETag dari response sebelumnya untuk cek 304")
    ),
    responses(
        (status = 200, description = "Paginated list of products", body = ApiResponse<ProductListResponse>),
        (status = 304, description = "Not Modified (ETag cocok)"),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 500, description = "Internal Server Error", body = ErrorResponse)
    )
)]
pub async fn get_products(
    State(state): State<AppState>,
    Query(params): Query<ProductQuery>,
    headers: HeaderMap,
) -> AppResult<Response> {
    let normalized_q = params
        .q
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());

    let cursor = params.cursor.unwrap_or(0).max(0);
    let limit = params.limit.unwrap_or(20).clamp(1, 100);

    let q_key = normalized_q.as_deref().unwrap_or("all");
    let cache_key = format!("products:q:{q_key}:c:{cursor}:l:{limit}");

    let payload: ProductListResponse = get_or_load(&state.redis, &cache_key, 30, || async {
        let q_for_db = normalized_q.clone();

        // Fetch limit + 1 rows so we know whether a next page exists without a COUNT(*) query.
        let mut rows = sqlx::query_as::<_, ProductItem>(
            r#"
            SELECT id, name, price_idr, stock
            FROM products
            WHERE ($1::text IS NULL OR name ILIKE '%' || $1 || '%')
              AND id > $2
            ORDER BY id ASC
            LIMIT $3
            "#,
        )
        .bind(q_for_db)
        .bind(cursor)
        .bind(limit + 1)
        .fetch_all(&state.db)
        .await?;

        let has_more = rows.len() > limit as usize;
        if has_more {
            rows.truncate(limit as usize);
        }
        let next_cursor = if has_more {
            rows.last().map(|p| p.id)
        } else {
            None
        };

        Ok(ProductListResponse {
            items: rows,
            next_cursor,
        })
    })
    .await?;

    let etag = compute_etag(&payload)?;

    let if_none_match = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());

    if if_none_match == Some(etag.as_str()) {
        return Ok((StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response());
    }

    Ok((
        StatusCode::OK,
        [(header::ETAG, etag)],
        ApiResponse::ok(payload),
    )
        .into_response())
}

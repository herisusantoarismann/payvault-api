use crate::{
    config::AppState,
    error::AppResult,
    infra::cache::{compute_etag, get_or_load},
    response::{ApiResponse, ErrorResponse},
};
use ::serde::{Deserialize, Serialize};
use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use sqlx::prelude::FromRow;
use utoipa::{IntoParams, ToSchema};

#[derive(Deserialize, IntoParams)]
pub struct ProductQuery {
    pub q: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema, FromRow)]
pub struct ProductItem {
    id: i32,

    #[schema(example = "Laptop")]
    name: String,

    #[schema(example = 300000)]
    price_idr: i64,

    #[schema(example = 1)]
    stock: i32,
}

#[utoipa::path(
        get,
        path = "/api/products",
        tag = "Products",
        params(
            ProductQuery,
            ("If-None-Match" = Option<String>, Header, description = "ETag dari response sebelumnya untuk cek 304")
        ),
        responses(
            (status = 200, description = "List of products", body = ApiResponse<Vec<ProductItem>>),
            (status = 304, description = "Not Modified (ETag cocok)"),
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

    let cache_key = match &normalized_q {
        Some(q) => format!("products:q:{q}"),
        None => "products:all".to_string(),
    };

    let products: Vec<ProductItem> = get_or_load(&state.redis, &cache_key, 30, || async {
        let q_for_db = normalized_q.clone();

        let rows = sqlx::query_as::<_, ProductItem>(
            r#"
            SELECT id, name, price_idr, stock
            FROM products
            WHERE ($1::text IS NULL OR name ILIKE '%' || $1 || '%')
            ORDER by name ASC
        "#,
        )
        .bind(q_for_db)
        .fetch_all(&state.db)
        .await?;

        Ok(rows)
    })
    .await?;

    let etag = compute_etag(&products)?;

    let if_none_match = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());

    if if_none_match == Some(etag.as_str()) {
        return Ok((StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response());
    }

    Ok((
        StatusCode::OK,
        [(header::ETAG, etag)],
        ApiResponse::ok(products),
    )
        .into_response())
}

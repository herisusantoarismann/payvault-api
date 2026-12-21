use crate::{
    config::AppState,
    error::{AppError, AppResult},
    infra::cache::invalidate_products,
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
    routes::mock_gateway::MockChargeResponse,
};

use super::OrderStatus;

use axum::{
    extract::{FromRequestParts, State},
    http::{request::Parts, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool};
use std::collections::HashSet;
use std::time::Duration;
use utoipa::ToSchema;
use uuid::Uuid;
use validator::Validate;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdempotencyStatus {
    Processing,
    Completed,
    Failed,
}

#[derive(Deserialize, Serialize, ToSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct ProductCheckoutItem {
    #[schema(example = 17)]
    pub product_id: i32,

    #[validate(range(min = 1, message = "Item quantity must be at least 1"))]
    #[schema(example = 2)]
    pub qty: i32,
}

pub struct IdempotencyKey(pub Uuid);

#[derive(Deserialize, Serialize, ToSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct ProductCheckoutRequest {
    #[validate(
        length(min = 1, message = "Order must contain at least 1 item"),
        nested
    )]
    pub items: Vec<ProductCheckoutItem>,

    #[schema(example = 300000)]
    pub expected_total: i64,
}

#[derive(Serialize, ToSchema)]
pub struct ProductCheckoutItemResponse {
    #[schema(example = 17)]
    pub id: i32,

    #[schema(example = "Pen")]
    pub name: String,

    #[schema(example = 300000)]
    pub price_idr: i64,

    #[schema(example = 2)]
    pub qty: i32,

    #[schema(example = 600000)]
    pub subtotal_idr: i64,
}

#[derive(Serialize, ToSchema)]
pub struct ProductCheckoutResponse {
    pub id: Uuid,
    pub products: Vec<ProductCheckoutItemResponse>,

    #[schema(example = 600000)]
    pub total_amount: i64,

    pub status: OrderStatus,

    #[schema(example = "https://www.example.org")]
    pub payment_url: String,
}

#[derive(FromRow)]
pub(crate) struct IdempotencyRow {
    pub(crate) payload_hash: String,
    pub(crate) status: IdempotencyStatus,
    pub(crate) response_code: Option<i32>,
    pub(crate) response_body: Option<Value>,
}

#[derive(FromRow)]
struct ProductLockedRow {
    id: i32,
    name: String,
    price_idr: i64,
}

pub fn extract_idempotency_key(headers: &HeaderMap) -> AppResult<Uuid> {
    let raw = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AppError::BadRequest("Missing required Idempotency-Key header".into())
        })?;

    Uuid::parse_str(raw)
        .map_err(|_| AppError::BadRequest("Idempotency-Key must be a valid UUID".into()))
}

pub fn check_no_duplicates(items: &[ProductCheckoutItem]) -> AppResult<()> {
    let mut seen = HashSet::with_capacity(items.len());

    for item in items {
        if !seen.insert(item.product_id) {
            return Err(AppError::BadRequest(format!(
                "Duplicate product ID {} in checkout items",
                item.product_id
            )));
        }
    }

    Ok(())
}

pub fn compute_payload_hash<T: Serialize>(data: &T) -> AppResult<String> {
    let json_bytes = serde_json::to_vec(data)
        .map_err(|e| AppError::Internal(format!("Failed to serialize payload: {e}")))?;
    let hash_bytes = Sha256::digest(&json_bytes);
    Ok(hex::encode(hash_bytes))
}

impl<S: Send + Sync> FromRequestParts<S> for IdempotencyKey {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let key = extract_idempotency_key(&parts.headers)?;
        Ok(Self(key))
    }
}

pub(crate) async fn mark_idempotency_failed(state: &AppState, scoped_idem_key: &str) {
    if let Err(err) = sqlx::query(
        r#"
            UPDATE idempotency_keys
            SET status = 'FAILED'
            WHERE key = $1
        "#,
    )
    .bind(scoped_idem_key)
    .execute(&state.db)
    .await
    {
        tracing::warn!(
            error = %err,
            key = %scoped_idem_key,
            "Gagal mengupdate idempotency_keys menjadi FAILED"
        );
    }

    let mut redis_conn = state.redis.clone();
    let del_res = tokio::time::timeout(
        Duration::from_millis(250),
        redis::cmd("DEL")
            .arg(format!("idem:{scoped_idem_key}"))
            .query_async::<()>(&mut redis_conn),
    )
    .await;
    match del_res {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(
                error = %err,
                key = %scoped_idem_key,
                "Failed to delete idempotency lock from Redis"
            );
        }
        Err(_) => {
            tracing::warn!(
                key = %scoped_idem_key,
                "Timed out deleting idempotency lock from Redis"
            );
        }
    }
}

async fn create_order_tx1(
    db: &PgPool,
    user_id: Uuid,
    payload: &ProductCheckoutRequest,
) -> AppResult<(Uuid, i64, Vec<ProductCheckoutItemResponse>)> {
    let mut tx = db.begin().await?;
    let mut total_amount: i64 = 0;
    let mut checkout_items = Vec::with_capacity(payload.items.len());

    for item in &payload.items {
        let product = sqlx::query_as::<_, ProductLockedRow>(
            r#"
                UPDATE products
                SET stock = stock - $1, version = version + 1, updated_at = NOW()
                WHERE id = $2 AND stock >= $1
                RETURNING id, name, price_idr
            "#,
        )
        .bind(item.qty)
        .bind(item.product_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            AppError::BadRequest(format!(
                "Insufficient stock for product {}",
                item.product_id
            ))
        })?;

        let subtotal = product.price_idr * (item.qty as i64);
        total_amount += subtotal;
        checkout_items.push(ProductCheckoutItemResponse {
            id: product.id,
            name: product.name,
            price_idr: product.price_idr,
            qty: item.qty,
            subtotal_idr: subtotal,
        });
    }

    if total_amount != payload.expected_total {
        return Err(AppError::Conflict(
            "Product prices have changed, please review your total and try again".into(),
        ));
    }

    let order_id = Uuid::new_v4();
    sqlx::query(
        r#"
            INSERT INTO orders (id, user_id, total_amount, status)
            VALUES ($1, $2, $3, 'CREATING_PAYMENT')
        "#,
    )
    .bind(order_id)
    .bind(user_id)
    .bind(total_amount)
    .execute(&mut *tx)
    .await?;

    for item in &checkout_items {
        sqlx::query(
            r#"
                INSERT INTO order_items (order_id, product_id, qty, unit_price)
                VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(order_id)
        .bind(item.id)
        .bind(item.qty)
        .bind(item.price_idr)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok((order_id, total_amount, checkout_items))
}

/// Creates a checkout order, reserves stock atomically, and generates a payment URL.
#[utoipa::path(
    post,
    path = "/api/checkout",
    tag = "Orders",
    params(
        ("Idempotency-Key" = Uuid, Header, description = "Unique UUID v4 per checkout attempt to prevent duplicate orders")
    ),
    request_body = ProductCheckoutRequest,
    responses(
        (status = 201, description = "Order created and awaiting payment (or replayed from idempotency cache)", body = ApiResponse<ProductCheckoutResponse>),
        (status = 400, description = "Invalid payload, missing/invalid Idempotency-Key, duplicate productId, or insufficient stock", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 409, description = "Price changed (expectedTotal mismatch), checkout still processing, or prior attempt failed", body = ErrorResponse),
        (status = 422, description = "Idempotency-Key reused with a different payload", body = ErrorResponse),
        (status = 503, description = "Payment gateway unavailable or circuit breaker open", body = ErrorResponse),
    )
)]
pub async fn checkout_products(
    State(state): State<AppState>,
    IdempotencyKey(idem_key): IdempotencyKey,
    auth: AuthUser,
    Json(mut payload): Json<ProductCheckoutRequest>,
) -> AppResult<Response> {
    payload.validate()?;

    check_no_duplicates(&payload.items)?;

    // Consistent Lock Ordering: selalu urutkan product_id ASC sebelum lock/insert DB
    payload.items.sort_by_key(|i| i.product_id);

    let payload_hash = compute_payload_hash(&payload)?;
    let scoped_idem_key = format!("checkout:{}:{}", auth.user_id, idem_key);

    let mut redis_conn = state.redis.clone();
    let lock_result = tokio::time::timeout(
        Duration::from_millis(250),
        redis::cmd("SET")
            .arg(format!("idem:{scoped_idem_key}"))
            .arg("PROCESSING")
            .arg("NX")
            .arg("EX")
            .arg(30)
            .query_async::<Option<String>>(&mut redis_conn),
    )
    .await;

    match lock_result {
        Ok(Ok(_)) => {}
        Ok(Err(err)) => {
            tracing::warn!(
                error = %err,
                key = %scoped_idem_key,
                "Redis unavailable during SET idempotency lock, continuing with Postgres"
            );
        }
        Err(_) => {
            tracing::warn!(
                key = %scoped_idem_key,
                "Redis timed out during SET idempotency lock, continuing with Postgres"
            );
        }
    }

    let inserted: Option<String> = sqlx::query_scalar(
        r#"
            INSERT INTO idempotency_keys (key, user_id, payload_hash, status)
            VALUES ($1, $2, $3, 'PROCESSING')
            ON CONFLICT (key) DO NOTHING
            RETURNING key
        "#,
    )
    .bind(&scoped_idem_key)
    .bind(auth.user_id)
    .bind(&payload_hash)
    .fetch_optional(&state.db)
    .await?;

    if inserted.is_none() {
        let existing = sqlx::query_as::<_, IdempotencyRow>(
            r#"
                SELECT payload_hash, status, response_code, response_body
                FROM idempotency_keys
                WHERE key = $1
            "#,
        )
        .bind(&scoped_idem_key)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::Conflict("Please retry your checkout request".into()))?;

        if existing.payload_hash != payload_hash {
            return Err(AppError::UnprocessableEntity(
                "Idempotency-Key was already used with a different request payload".into(),
            ));
        }

        match existing.status {
            IdempotencyStatus::Processing => {
                return Err(AppError::Conflict(
                    "This checkout is still being processed, please wait".into(),
                ));
            }
            IdempotencyStatus::Completed => {
                let code = existing
                    .response_code
                    .and_then(|c| StatusCode::from_u16(c as u16).ok())
                    .unwrap_or(StatusCode::CREATED);
                let body = existing.response_body.unwrap_or(Value::Null);
                return Ok((code, Json(body)).into_response());
            }
            IdempotencyStatus::Failed => {
                return Err(AppError::Conflict(
                    "The previous checkout attempt failed, please retry with a new Idempotency-Key"
                        .into(),
                ));
            }
        }
    }

    let (order_id, total_amount, checkout_items) =
        match create_order_tx1(&state.db, auth.user_id, &payload).await {
            Ok(res) => res,
            Err(err) => {
                mark_idempotency_failed(&state, &scoped_idem_key).await;
                return Err(err);
            }
        };
    invalidate_products(&state.redis).await;

    let gateway_res: Result<MockChargeResponse, AppError> = state
        .gateway_cb
        .call(|| async {
            let resp = state
                .http
                .post(&state.payment_gateway_url)
                .json(&serde_json::json!({
                    "order_id": order_id,
                    "amount": total_amount,
                }))
                .send()
                .await
                .map_err(|e| {
                    tracing::warn!(error = %e, order_id = %order_id, "Payment gateway request failed");
                    AppError::ServiceUnavailable(
                        "Payment gateway is currently unreachable, please try again shortly".into(),
                    )
                })?;

            if !resp.status().is_success() {
                tracing::warn!(status = %resp.status(), order_id = %order_id, "Payment gateway returned error status");
                return Err(AppError::ServiceUnavailable(
                    "Payment gateway returned an error, please try again shortly".into(),
                ));
            }

            resp.json::<MockChargeResponse>()
                .await
                .map_err(|e| AppError::Internal(format!("Invalid gateway response: {e}")))
        })
        .await;
    match gateway_res {
        Ok(gw) => {
            let checkout_response = ProductCheckoutResponse {
                id: order_id,
                products: checkout_items,
                status: OrderStatus::WaitingPayment,
                payment_url: gw.payment_url.clone(),
                total_amount: total_amount,
            };
            let (status_code, Json(envelope)) = ApiResponse::created(checkout_response);
            let response_json: Value = serde_json::to_value(&envelope).map_err(|e| {
                AppError::Internal(format!("Failed to serialize checkout response: {e}"))
            })?;

            let mut tx = state.db.begin().await?;

            sqlx::query(
                r#"
                    UPDATE orders
                    SET status = 'WAITING_PAYMENT', payment_url = $1, version = version + 1, updated_at = NOW()
                    WHERE id = $2 AND status = 'CREATING_PAYMENT'
                "#,
            )
            .bind(&gw.payment_url)
            .bind(order_id)
            .execute(&mut *tx)
            .await?;

            sqlx::query(
                r#"
                    UPDATE idempotency_keys
                    SET status = 'COMPLETED', response_code = $1, response_body = $2
                    WHERE key = $3
                "#,
            )
            .bind(status_code.as_u16() as i32)
            .bind(&response_json)
            .bind(&scoped_idem_key)
            .execute(&mut *tx)
            .await?;

            tx.commit().await?;

            return Ok((status_code, Json(envelope)).into_response());
        }
        Err(err) => {
            let mut tx = state.db.begin().await?;

            sqlx::query(
                r#"
                    UPDATE orders
                    SET status = 'FAILED', version = version + 1, updated_at = NOW()
                    WHERE id = $1 AND status = 'CREATING_PAYMENT'
                "#,
            )
            .bind(&order_id)
            .execute(&mut *tx)
            .await?;

            for item in checkout_items {
                sqlx::query(
                    r#"
                        UPDATE products
                        SET stock = stock + $1, version = version + 1, updated_at = NOW()
                        WHERE id = $2
                    "#,
                )
                .bind(&item.qty)
                .bind(&item.id)
                .execute(&mut *tx)
                .await?;
            }

            tx.commit().await?;

            invalidate_products(&state.redis).await;
            mark_idempotency_failed(&state, &scoped_idem_key).await;

            return Err(err);
        }
    }
}

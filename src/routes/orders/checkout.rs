use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use utoipa::ToSchema;
use uuid::Uuid;
use validator::Validate;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    infra::{
        cache::invalidate_products,
        idempotency::{
            attach_order_id, claim_idempotency_key, clear_redis_idempotency_lock,
            complete_idempotency_key, compute_payload_hash, mark_idempotency_failed,
            IdempotencyClaim, IdempotencyKey,
        },
    },
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
    routes::mock_gateway::MockChargeResponse,
};

use super::{restore_order_stock, OrderStatus};

#[derive(Deserialize, Serialize, ToSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct ProductCheckoutItem {
    #[schema(example = 17)]
    pub product_id: i32,

    #[validate(range(
        min = 1,
        max = 1000,
        message = "Item quantity must be between 1 and 1000"
    ))]
    #[schema(example = 2)]
    pub qty: i32,
}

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
struct ProductLockedRow {
    id: i32,
    name: String,
    price_idr: i64,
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

async fn create_order_tx1(
    db: &PgPool,
    user_id: Uuid,
    scoped_idem_key: &str,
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

        let subtotal = product
            .price_idr
            .checked_mul(item.qty as i64)
            .ok_or_else(|| AppError::BadRequest("Order subtotal exceeds supported range".into()))?;
        total_amount = total_amount
            .checked_add(subtotal)
            .ok_or_else(|| AppError::BadRequest("Order total exceeds supported range".into()))?;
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
            VALUES ($1, $2, $3, $4)
        "#,
    )
    .bind(order_id)
    .bind(user_id)
    .bind(total_amount)
    .bind(OrderStatus::CreatingPayment)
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

    attach_order_id(&mut tx, scoped_idem_key, order_id).await?;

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

    // Consistent lock ordering: sort product_id ASC before locking/updating DB rows.
    payload.items.sort_by_key(|i| i.product_id);

    let payload_hash = compute_payload_hash(&payload)?;
    let scoped_idem_key = format!("checkout:{}:{}", auth.user_id, idem_key);

    if let IdempotencyClaim::Replay(resp) = claim_idempotency_key(
        &state,
        &scoped_idem_key,
        auth.user_id,
        &payload_hash,
        "checkout",
        StatusCode::CREATED,
    )
    .await?
    {
        return Ok(resp);
    }

    let (order_id, total_amount, checkout_items) =
        match create_order_tx1(&state.db, auth.user_id, &scoped_idem_key, &payload).await {
            Ok(res) => res,
            Err(err) => {
                mark_idempotency_failed(&state, &scoped_idem_key).await;
                return Err(err);
            }
        };
    invalidate_products(&state.redis).await;

    let request_dispatched = Arc::new(AtomicBool::new(false));
    let definite_reject = Arc::new(AtomicBool::new(false));
    let dispatched_ref = request_dispatched.clone();
    let reject_ref = definite_reject.clone();

    let http_client = state.http.clone();
    let gw_url = state.payment_gateway_url.clone();
    let gateway_res: Result<MockChargeResponse, AppError> = state
        .gateway_cb
        .call(|| async move {
            dispatched_ref.store(true, Ordering::SeqCst);
            let resp = http_client
                .post(&gw_url)
                .json(&serde_json::json!({
                    "order_id": order_id,
                    "amount": total_amount,
                }))
                .send()
                .await
                .map_err(|e| {
                    if e.is_connect() {
                        reject_ref.store(true, Ordering::SeqCst);
                    }
                    tracing::warn!(error = %e, order_id = %order_id, is_timeout = e.is_timeout(), "Payment gateway request failed");
                    AppError::ServiceUnavailable(
                        "Payment gateway is currently unreachable, please try again shortly".into(),
                    )
                })?;

            if resp.status().is_client_error() {
                reject_ref.store(true, Ordering::SeqCst);
                tracing::warn!(status = %resp.status(), order_id = %order_id, "Payment gateway rejected checkout request (4xx)");
                return Err(AppError::BadRequest(
                    "Payment gateway rejected the checkout request".into(),
                ));
            }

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
            let mut tx = state.db.begin().await?;

            // Keep PAID if a fast webhook already finalized the order before Tx #2 ran.
            let updated_status: Option<OrderStatus> = sqlx::query_scalar(
                r#"
                    UPDATE orders
                    SET status = $1, payment_url = $2, version = version + 1, updated_at = NOW()
                    WHERE id = $3 AND status = $4
                    RETURNING status
                "#,
            )
            .bind(OrderStatus::WaitingPayment)
            .bind(&gw.payment_url)
            .bind(order_id)
            .bind(OrderStatus::CreatingPayment)
            .fetch_optional(&mut *tx)
            .await?;

            let final_status = match updated_status {
                Some(status) => status,
                None => {
                    sqlx::query_scalar("SELECT status FROM orders WHERE id = $1")
                        .bind(order_id)
                        .fetch_one(&mut *tx)
                        .await?
                }
            };

            let checkout_response = ProductCheckoutResponse {
                id: order_id,
                products: checkout_items,
                status: final_status,
                payment_url: gw.payment_url,
                total_amount,
            };
            let (status_code, Json(envelope)) = ApiResponse::created(checkout_response);
            let response_json: Value = serde_json::to_value(&envelope).map_err(|e| {
                AppError::Internal(format!("Failed to serialize checkout response: {e}"))
            })?;

            complete_idempotency_key(&mut tx, &scoped_idem_key, status_code, &response_json)
                .await?;
            tx.commit().await?;
            clear_redis_idempotency_lock(&state.redis, &scoped_idem_key).await;

            Ok((status_code, Json(envelope)).into_response())
        }
        Err(err) => {
            let can_compensate = !request_dispatched.load(Ordering::SeqCst)
                || definite_reject.load(Ordering::SeqCst);

            if can_compensate {
                let mut tx = state.db.begin().await?;

                let compensated = sqlx::query(
                    r#"
                        UPDATE orders
                        SET status = $1, version = version + 1, updated_at = NOW()
                        WHERE id = $2 AND status = $3
                    "#,
                )
                .bind(OrderStatus::Failed)
                .bind(order_id)
                .bind(OrderStatus::CreatingPayment)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    == 1;

                if compensated {
                    restore_order_stock(&mut tx, order_id).await?;
                    tx.commit().await?;

                    invalidate_products(&state.redis).await;
                    mark_idempotency_failed(&state, &scoped_idem_key).await;
                } else {
                    // A webhook (or the reconciler) already finalized this order: it restored
                    // the stock and resolved the idempotency key, so restoring again would
                    // double-count stock. Only release our Redis lock.
                    tx.rollback().await?;
                    clear_redis_idempotency_lock(&state.redis, &scoped_idem_key).await;
                }
            } else {
                tracing::warn!(
                    order_id = %order_id,
                    key = %scoped_idem_key,
                    "Ambiguous gateway failure; leaving order in CREATING_PAYMENT for reconciliation"
                );
            }

            Err(err)
        }
    }
}

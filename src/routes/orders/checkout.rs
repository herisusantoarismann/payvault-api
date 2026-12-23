use std::collections::{HashMap, HashSet};

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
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
pub struct ProductCheckoutRequest {
    #[validate(
        length(
            min = 1,
            max = 100,
            message = "Order must contain between 1 and 100 items"
        ),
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

async fn lock_products_in_id_order(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    product_ids: &[i32],
) -> Result<(), sqlx::Error> {
    sqlx::query_scalar!(
        r#"
            SELECT id
            FROM products
            WHERE id = ANY($1)
            ORDER BY id ASC
            FOR UPDATE
        "#,
        product_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(())
}

async fn create_order_tx1(
    db: &PgPool,
    user_id: Uuid,
    scoped_idem_key: &str,
    payload: &ProductCheckoutRequest,
) -> AppResult<(Uuid, i64, Vec<ProductCheckoutItemResponse>)> {
    let mut tx = db.begin().await?;

    let product_ids: Vec<i32> = payload.items.iter().map(|i| i.product_id).collect();
    let qtys: Vec<i32> = payload.items.iter().map(|i| i.qty).collect();

    // `UPDATE ... FROM unnest(...)` locks rows in join-plan order, not by id. Take the row
    // locks explicitly in ascending id order first so concurrent checkouts, cancels and
    // webhooks always acquire product locks in the same order (no deadlocks).
    lock_products_in_id_order(&mut tx, &product_ids).await?;

    let updated_rows = sqlx::query_as!(
        ProductLockedRow,
        r#"
            UPDATE products p
            SET stock = p.stock - v.qty,
                version = p.version + 1,
                updated_at = NOW()
            FROM unnest($1::int[], $2::int[]) AS v(id, qty)
            WHERE p.id = v.id AND p.stock >= v.qty
            RETURNING p.id, p.name, p.price_idr
        "#,
        &product_ids,
        &qtys,
    )
    .fetch_all(&mut *tx)
    .await?;

    if updated_rows.len() != payload.items.len() {
        return Err(AppError::BadRequest(
            "Insufficient stock or unknown product in checkout items".into(),
        ));
    }

    let mut total_amount: i64 = 0;
    let mut checkout_items = Vec::with_capacity(payload.items.len());
    let mut unit_prices = Vec::with_capacity(payload.items.len());

    let products_by_id: HashMap<i32, &ProductLockedRow> =
        updated_rows.iter().map(|p| (p.id, p)).collect();

    for item in &payload.items {
        let product = products_by_id.get(&item.product_id).ok_or_else(|| {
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
        unit_prices.push(product.price_idr);
        checkout_items.push(ProductCheckoutItemResponse {
            id: product.id,
            name: product.name.clone(),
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
    sqlx::query!(
        r#"
            INSERT INTO orders (id, user_id, total_amount, status)
            VALUES ($1, $2, $3, $4)
        "#,
        order_id,
        user_id,
        total_amount,
        OrderStatus::CreatingPayment as OrderStatus,
    )
    .execute(&mut *tx)
    .await?;

    sqlx::query!(
        r#"
            INSERT INTO order_items (order_id, product_id, qty, unit_price)
            SELECT $1, v.product_id, v.qty, v.unit_price
            FROM unnest($2::int[], $3::int[], $4::bigint[]) AS v(product_id, qty, unit_price)
        "#,
        order_id,
        &product_ids,
        &qtys,
        &unit_prices,
    )
    .execute(&mut *tx)
    .await?;

    attach_order_id(&mut tx, scoped_idem_key, order_id).await?;

    tx.commit().await?;
    Ok((order_id, total_amount, checkout_items))
}

enum GatewayOutcome {
    Accepted(MockChargeResponse),
    DefiniteReject(AppError),
    Ambiguous(AppError),
}

async fn charge_gateway(state: &AppState, order_id: Uuid, total_amount: i64) -> GatewayOutcome {
    let http_client = state.http.clone();
    let gw_url = state.config.payment_gateway_url.clone();

    let result = state
        .gateway_cb
        .call_classified(
            || async move {
                let resp = match http_client
                    .post(&gw_url)
                    .json(&serde_json::json!({
                        "order_id": order_id,
                        "amount": total_amount,
                    }))
                    .send()
                    .await
                {
                    Ok(resp) => resp,
                    Err(e) => {
                        tracing::warn!(error = %e, order_id = %order_id, is_timeout = e.is_timeout(), "Payment gateway request failed");
                        let err = AppError::ServiceUnavailable(
                            "Payment gateway is currently unreachable, please try again shortly"
                                .into(),
                        );
                        return if e.is_connect() {
                            GatewayOutcome::DefiniteReject(err)
                        } else {
                            GatewayOutcome::Ambiguous(err)
                        };
                    }
                };

                if resp.status().is_client_error() {
                    tracing::warn!(status = %resp.status(), order_id = %order_id, "Payment gateway rejected checkout request (4xx)");
                    return GatewayOutcome::DefiniteReject(AppError::BadRequest(
                        "Payment gateway rejected the checkout request".into(),
                    ));
                }

                if !resp.status().is_success() {
                    tracing::warn!(status = %resp.status(), order_id = %order_id, "Payment gateway returned error status");
                    return GatewayOutcome::Ambiguous(AppError::ServiceUnavailable(
                        "Payment gateway returned an error, please try again shortly".into(),
                    ));
                }

                match resp.json::<MockChargeResponse>().await {
                    Ok(body) => GatewayOutcome::Accepted(body),
                    Err(e) => GatewayOutcome::Ambiguous(AppError::Internal(format!(
                        "Invalid gateway response: {e}"
                    ))),
                }
            },
            |outcome| match outcome {
                GatewayOutcome::Accepted(_) => false,
                GatewayOutcome::DefiniteReject(err) | GatewayOutcome::Ambiguous(err) => {
                    matches!(err, AppError::ServiceUnavailable(_) | AppError::Internal(_))
                }
            },
        )
        .await;

    match result {
        Ok(outcome) => outcome,
        Err(open_err) => GatewayOutcome::DefiniteReject(open_err),
    }
}

async fn finalize_success(
    state: &AppState,
    order_id: Uuid,
    scoped_idem_key: &str,
    total_amount: i64,
    checkout_items: Vec<ProductCheckoutItemResponse>,
    gw: MockChargeResponse,
) -> AppResult<Response> {
    let mut tx = state.db.begin().await?;

    let updated_status = sqlx::query_scalar!(
        r#"
            UPDATE orders
            SET status = $1, payment_url = $2, version = version + 1, updated_at = NOW()
            WHERE id = $3 AND status = $4
            RETURNING status AS "status: OrderStatus"
        "#,
        OrderStatus::WaitingPayment as OrderStatus,
        &gw.payment_url,
        order_id,
        OrderStatus::CreatingPayment as OrderStatus,
    )
    .fetch_optional(&mut *tx)
    .await?;

    let final_status = match updated_status {
        Some(status) => status,
        None => {
            sqlx::query_scalar!(
                r#"SELECT status AS "status: OrderStatus" FROM orders WHERE id = $1"#,
                order_id,
            )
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
    let response_json: Value = serde_json::to_value(&envelope)
        .map_err(|e| AppError::Internal(format!("Failed to serialize checkout response: {e}")))?;

    complete_idempotency_key(&mut tx, scoped_idem_key, status_code, &response_json).await?;
    tx.commit().await?;
    clear_redis_idempotency_lock(&state.redis, scoped_idem_key).await;

    Ok((status_code, Json(envelope)).into_response())
}

async fn compensate_or_defer(
    state: &AppState,
    order_id: Uuid,
    scoped_idem_key: &str,
    can_compensate: bool,
) -> AppResult<()> {
    if !can_compensate {
        tracing::warn!(
            order_id = %order_id,
            key = %scoped_idem_key,
            "Ambiguous gateway failure; leaving order in CREATING_PAYMENT for reconciliation"
        );
        return Ok(());
    }

    let mut tx = state.db.begin().await?;

    let compensated = sqlx::query!(
        r#"
            UPDATE orders
            SET status = $1, version = version + 1, updated_at = NOW()
            WHERE id = $2 AND status = $3
        "#,
        OrderStatus::Failed as OrderStatus,
        order_id,
        OrderStatus::CreatingPayment as OrderStatus,
    )
    .execute(&mut *tx)
    .await?
    .rows_affected()
        == 1;

    if compensated {
        restore_order_stock(&mut tx, order_id).await?;
        tx.commit().await?;

        invalidate_products(&state.redis).await;
        mark_idempotency_failed(state, scoped_idem_key).await;
    } else {
        tx.rollback().await?;
        clear_redis_idempotency_lock(&state.redis, scoped_idem_key).await;
    }

    Ok(())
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
        (status = 400, description = "Invalid payload, missing/invalid Idempotency-Key, duplicate product_id, or insufficient stock", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 409, description = "Price changed (expected_total mismatch), checkout still processing, or prior attempt failed", body = ErrorResponse),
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

    match charge_gateway(&state, order_id, total_amount).await {
        GatewayOutcome::Accepted(gw) => {
            finalize_success(
                &state,
                order_id,
                &scoped_idem_key,
                total_amount,
                checkout_items,
                gw,
            )
            .await
        }
        GatewayOutcome::DefiniteReject(err) => {
            compensate_or_defer(&state, order_id, &scoped_idem_key, true).await?;
            Err(err)
        }
        GatewayOutcome::Ambiguous(err) => {
            compensate_or_defer(&state, order_id, &scoped_idem_key, false).await?;
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request_with_items(count: i32) -> ProductCheckoutRequest {
        ProductCheckoutRequest {
            items: (1..=count)
                .map(|product_id| ProductCheckoutItem { product_id, qty: 1 })
                .collect(),
            expected_total: 0,
        }
    }

    #[test]
    fn checkout_accepts_up_to_100_items() {
        assert!(request_with_items(1).validate().is_ok());
        assert!(request_with_items(100).validate().is_ok());
    }

    #[test]
    fn checkout_rejects_empty_or_more_than_100_items() {
        for count in [0, 101] {
            let err: AppError = request_with_items(count).validate().unwrap_err().into();
            assert!(
                matches!(err, AppError::BadRequest(ref msg) if msg == "Order must contain between 1 and 100 items"),
                "count {count}: {err:?}"
            );
        }
    }
}

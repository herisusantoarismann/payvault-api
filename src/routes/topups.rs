//! Wallet top-ups: the only way money enters a user wallet.
//!
//! Flow: `POST /api/wallet/topups` creates a `PENDING` row and asks the gateway for a payment
//! link. The gateway later calls `POST /api/webhooks/payment` with the top-up id as its
//! reference; a `PAID` event posts a balanced `SYSTEM_CLEARING -> USER_WALLET` ledger
//! transaction and marks the top-up `SUCCEEDED`, all in one database transaction.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use utoipa::ToSchema;
use uuid::Uuid;
use validator::Validate;

use crate::{
    config::AppState,
    domain::{AccountType, EntryType, TopupStatus},
    error::{AppError, AppResult},
    infra::idempotency::{
        claim_idempotency_key, clear_redis_idempotency_lock, complete_idempotency_key,
        compute_payload_hash, mark_idempotency_failed, IdempotencyClaim, IdempotencyKey,
    },
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
    routes::{users::lock_active_users_shared, webhooks::PaymentWebhookEvent},
    services::payment_gateway::{charge_gateway, GatewayOutcome},
};

pub const MIN_TOPUP_AMOUNT: i64 = 10_000;
pub const MAX_TOPUP_AMOUNT: i64 = 50_000_000;

#[derive(Deserialize, Serialize, ToSchema, Validate)]
pub struct TopupRequest {
    /// Amount in IDR (whole rupiah).
    #[validate(range(
        min = 10_000,
        max = 50_000_000,
        message = "Top-up amount must be between 10000 and 50000000 IDR"
    ))]
    #[schema(example = 100000)]
    pub amount: i64,
}

#[derive(Serialize, ToSchema)]
pub struct TopupResponse {
    id: Uuid,
    amount: i64,
    status: TopupStatus,
    payment_url: Option<String>,
    created_at: DateTime<Utc>,
}

/// Row locked by the payment webhook.
pub struct TopupWebhookRow {
    pub id: Uuid,
    pub account_id: Uuid,
    pub amount: i64,
    pub status: TopupStatus,
}

async fn insert_pending_topup(db: &PgPool, user_id: Uuid, amount: i64) -> AppResult<TopupResponse> {
    let mut tx = db.begin().await?;

    // Serializes with account deletion: a deleted user cannot start a top-up, and a deletion
    // cannot slip in between and miss this PENDING row.
    if lock_active_users_shared(&mut tx, &[user_id])
        .await?
        .is_empty()
    {
        return Err(AppError::NotFound("Wallet not found".into()));
    }

    let topup = sqlx::query_as!(
        TopupResponse,
        r#"
            INSERT INTO wallet_topups (user_id, account_id, amount)
            SELECT $1, a.id, $3
            FROM accounts a
            WHERE a.user_id = $1 AND a.account_type = $2
            RETURNING id, amount, status AS "status: TopupStatus", payment_url, created_at
        "#,
        user_id,
        AccountType::UserWallet as AccountType,
        amount,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Wallet not found".into()))?;

    tx.commit().await?;
    Ok(topup)
}

async fn finalize_topup(
    state: &AppState,
    scoped_idem_key: &str,
    topup_id: Uuid,
    payment_url: &str,
) -> AppResult<Response> {
    let mut tx = state.db.begin().await?;

    // The webhook may already have resolved the top-up; return whatever status it has now.
    let topup = sqlx::query_as!(
        TopupResponse,
        r#"
            UPDATE wallet_topups
            SET payment_url = $1, updated_at = NOW()
            WHERE id = $2
            RETURNING id, amount, status AS "status: TopupStatus", payment_url, created_at
        "#,
        payment_url,
        topup_id,
    )
    .fetch_one(&mut *tx)
    .await?;

    let (status_code, Json(envelope)) = ApiResponse::created(topup);
    let response_json: Value = serde_json::to_value(&envelope)
        .map_err(|e| AppError::Internal(format!("Failed to serialize top-up response: {e}")))?;

    complete_idempotency_key(&mut tx, scoped_idem_key, status_code, &response_json).await?;
    tx.commit().await?;
    clear_redis_idempotency_lock(&state.redis, scoped_idem_key).await;

    Ok((status_code, Json(envelope)).into_response())
}

async fn fail_pending_topup(db: &PgPool, topup_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
            UPDATE wallet_topups
            SET status = $1, updated_at = NOW()
            WHERE id = $2 AND status = $3
        "#,
        TopupStatus::Failed as TopupStatus,
        topup_id,
        TopupStatus::Pending as TopupStatus,
    )
    .execute(db)
    .await?;
    Ok(())
}

/// Starts a wallet top-up and returns the gateway payment link.
#[utoipa::path(
    post,
    path = "/api/wallet/topups",
    tag = "Wallet",
    params(
        ("Idempotency-Key" = Uuid, Header, description = "Unique UUID v4 per top-up attempt to prevent duplicate payment links")
    ),
    request_body = TopupRequest,
    responses(
        (status = 201, description = "Top-up created and awaiting payment (or replayed from idempotency cache)", body = ApiResponse<TopupResponse>),
        (status = 400, description = "Amount out of range or missing/invalid Idempotency-Key", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Wallet not found", body = ErrorResponse),
        (status = 409, description = "Top-up still processing or prior attempt failed", body = ErrorResponse),
        (status = 422, description = "Idempotency-Key reused with a different payload", body = ErrorResponse),
        (status = 503, description = "Payment gateway unavailable or circuit breaker open", body = ErrorResponse),
    )
)]
pub async fn create_topup(
    State(state): State<AppState>,
    IdempotencyKey(idem_key): IdempotencyKey,
    auth: AuthUser,
    Json(payload): Json<TopupRequest>,
) -> AppResult<Response> {
    payload.validate()?;

    let payload_hash = compute_payload_hash(&payload)?;
    let scoped_idem_key = format!("topup:{}:{}", auth.user_id, idem_key);

    if let IdempotencyClaim::Replay(resp) = claim_idempotency_key(
        &state,
        &scoped_idem_key,
        auth.user_id,
        &payload_hash,
        "top-up",
        StatusCode::CREATED,
    )
    .await?
    {
        return Ok(resp);
    }

    let topup = match insert_pending_topup(&state.db, auth.user_id, payload.amount).await {
        Ok(topup) => topup,
        Err(err) => {
            mark_idempotency_failed(&state, &scoped_idem_key).await;
            return Err(err);
        }
    };

    let result = match charge_gateway(&state, topup.id, topup.amount).await {
        GatewayOutcome::Accepted(gw) => {
            finalize_topup(&state, &scoped_idem_key, topup.id, &gw.payment_url).await
        }
        GatewayOutcome::DefiniteReject(err) => {
            fail_pending_topup(&state.db, topup.id).await?;
            Err(err)
        }
        GatewayOutcome::Ambiguous(err) => {
            // No stock or money is held here, so unlike checkout there is nothing to reconcile
            // eagerly: the client never received a payment link, and the gateway's own
            // FAILED/EXPIRED webhook resolves the PENDING row if a charge was created.
            tracing::warn!(topup_id = %topup.id, "Ambiguous gateway failure during top-up");
            Err(err)
        }
    };

    if result.is_err() {
        // Let the client retry with a fresh Idempotency-Key.
        mark_idempotency_failed(&state, &scoped_idem_key).await;
    }
    result
}

/// Returns one of the authenticated user's top-ups.
#[utoipa::path(
    get,
    path = "/api/wallet/topups/{id}",
    tag = "Wallet",
    params(
        ("id" = Uuid, Path, description = "Top-up ID")
    ),
    responses(
        (status = 200, description = "Top-up status", body = ApiResponse<TopupResponse>),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Top-up not found", body = ErrorResponse),
    )
)]
pub async fn get_topup(
    State(state): State<AppState>,
    auth: AuthUser,
    Path(topup_id): Path<Uuid>,
) -> AppResult<Json<ApiResponse<TopupResponse>>> {
    let topup = sqlx::query_as!(
        TopupResponse,
        r#"
            SELECT id, amount, status AS "status: TopupStatus", payment_url, created_at
            FROM wallet_topups
            WHERE id = $1 AND user_id = $2
        "#,
        topup_id,
        auth.user_id,
    )
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Top-up not found".into()))?;

    Ok(ApiResponse::ok(topup))
}

/// Locks the top-up with this id, if the webhook reference is a top-up.
pub async fn lock_topup_for_webhook(
    tx: &mut Transaction<'_, Postgres>,
    reference_id: Uuid,
) -> Result<Option<TopupWebhookRow>, sqlx::Error> {
    sqlx::query_as!(
        TopupWebhookRow,
        r#"
            SELECT id, account_id, amount, status AS "status: TopupStatus"
            FROM wallet_topups
            WHERE id = $1
            FOR UPDATE
        "#,
        reference_id,
    )
    .fetch_optional(&mut **tx)
    .await
}

/// Applies a gateway event to a locked top-up. Returns the webhook response message.
pub async fn apply_topup_webhook(
    tx: &mut Transaction<'_, Postgres>,
    topup: TopupWebhookRow,
    event: PaymentWebhookEvent,
    paid_amount: i64,
) -> AppResult<&'static str> {
    let target = match event {
        PaymentWebhookEvent::Paid => TopupStatus::Succeeded,
        PaymentWebhookEvent::Failed => TopupStatus::Failed,
        PaymentWebhookEvent::Expired => TopupStatus::Expired,
    };

    // Gateways retry webhooks; a repeat of the event that already applied is a no-op.
    if topup.status == TopupStatus::Succeeded || topup.status == target {
        return Ok("Already processed");
    }
    if topup.status.is_terminal() {
        return Err(AppError::Conflict(
            "Top-up cannot transition from its current status".into(),
        ));
    }

    let ledger_transaction_id = if target == TopupStatus::Succeeded {
        if paid_amount != topup.amount {
            return Err(AppError::BadRequest("Payment amount mismatch".into()));
        }
        Some(post_topup_ledger(tx, topup.id, topup.account_id, topup.amount).await?)
    } else {
        None
    };

    sqlx::query!(
        r#"
            UPDATE wallet_topups
            SET status = $1, ledger_transaction_id = $2, updated_at = NOW()
            WHERE id = $3
        "#,
        target as TopupStatus,
        ledger_transaction_id,
        topup.id,
    )
    .execute(&mut **tx)
    .await?;

    Ok("Webhook processed")
}

/// Returns the id of a system account, creating it on first use.
async fn system_account_id(
    tx: &mut Transaction<'_, Postgres>,
    account_type: AccountType,
) -> Result<Uuid, sqlx::Error> {
    sqlx::query!(
        r#"
            INSERT INTO accounts (user_id, account_type, cached_balance)
            VALUES (NULL, $1, 0)
            ON CONFLICT (account_type) WHERE user_id IS NULL DO NOTHING
        "#,
        account_type as AccountType,
    )
    .execute(&mut **tx)
    .await?;

    sqlx::query_scalar!(
        "SELECT id FROM accounts WHERE user_id IS NULL AND account_type = $1",
        account_type as AccountType,
    )
    .fetch_one(&mut **tx)
    .await
}

/// Posts a balanced top-up: SYSTEM_CLEARING goes down by `amount`, the wallet goes up.
async fn post_topup_ledger(
    tx: &mut Transaction<'_, Postgres>,
    topup_id: Uuid,
    wallet_account_id: Uuid,
    amount: i64,
) -> Result<Uuid, sqlx::Error> {
    let clearing_account_id = system_account_id(tx, AccountType::SystemClearing).await?;

    // Same ascending-id lock order as wallet transfers, so the two never deadlock.
    sqlx::query_scalar!(
        "SELECT id FROM accounts WHERE id = ANY($1) ORDER BY id ASC FOR UPDATE",
        &[clearing_account_id, wallet_account_id][..],
    )
    .fetch_all(&mut **tx)
    .await?;

    sqlx::query!(
        r#"
            UPDATE accounts
            SET cached_balance = cached_balance
                + CASE WHEN id = $2 THEN -$1::bigint ELSE $1::bigint END
            WHERE id = ANY(ARRAY[$2, $3]::uuid[])
        "#,
        amount,
        clearing_account_id,
        wallet_account_id,
    )
    .execute(&mut **tx)
    .await?;

    let transaction_id = Uuid::new_v4();
    sqlx::query!(
        r#"
            INSERT INTO ledger_entries (transaction_id, account_id, amount, entry_type, reference_id)
            VALUES
                ($1, $2, -$4::bigint, $5, $7),
                ($1, $3, $4::bigint, $6, $7)
        "#,
        transaction_id,
        clearing_account_id,
        wallet_account_id,
        amount,
        EntryType::TopupOut as EntryType,
        EntryType::TopupIn as EntryType,
        topup_id.to_string(),
    )
    .execute(&mut **tx)
    .await?;

    Ok(transaction_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topup_amount_bounds_are_enforced() {
        for amount in [MIN_TOPUP_AMOUNT, MAX_TOPUP_AMOUNT] {
            assert!(TopupRequest { amount }.validate().is_ok(), "{amount}");
        }
        for amount in [0, -1, MIN_TOPUP_AMOUNT - 1, MAX_TOPUP_AMOUNT + 1] {
            let err: AppError = TopupRequest { amount }.validate().unwrap_err().into();
            assert!(matches!(err, AppError::BadRequest(_)), "{amount}: {err:?}");
        }
    }
}

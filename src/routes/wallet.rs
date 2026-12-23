use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::{
    config::AppState,
    domain::{AccountType, EntryType},
    error::{AppError, AppResult},
    infra::{
        cursor::{decode_cursor, encode_cursor},
        idempotency::{
            claim_idempotency_key, clear_redis_idempotency_lock, complete_idempotency_key,
            compute_payload_hash, mark_idempotency_failed, IdempotencyClaim, IdempotencyKey,
        },
    },
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
    routes::users::lock_active_users_shared,
};

#[derive(Deserialize, IntoParams)]
pub struct WalletQuery {
    pub cursor: Option<String>,

    #[param(example = 20, minimum = 1, maximum = 100)]
    pub limit: Option<i64>,
}

struct WalletAccountRow {
    id: Uuid,
    cached_balance: i64,
}

struct AccountOwnerRow {
    id: Uuid,
    user_id: Uuid,
}

#[derive(Serialize, ToSchema)]
pub struct LedgerEntryItem {
    id: i64,
    transaction_id: Uuid,
    amount: i64,
    entry_type: EntryType,
    reference_id: Option<String>,
    created_at: DateTime<Utc>,
}

#[derive(Serialize, ToSchema)]
pub struct WalletResponse {
    account_id: Uuid,
    balance: i64,
    entries: Vec<LedgerEntryItem>,
    next_cursor: Option<String>,
}

/// Returns the authenticated user's wallet balance and cursor-paginated ledger entries.
#[utoipa::path(
    get,
    path = "/api/wallet",
    tag = "Wallet",
    params(WalletQuery),
    responses(
        (status = 200, description = "Wallet balance and paginated ledger entries", body = ApiResponse<WalletResponse>),
        (status = 400, description = "Invalid query parameter or cursor format", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Wallet not found", body = ErrorResponse),
    )
)]
pub async fn wallet(
    State(state): State<AppState>,
    Query(params): Query<WalletQuery>,
    auth: AuthUser,
) -> AppResult<Json<ApiResponse<WalletResponse>>> {
    let limit = params.limit.unwrap_or(20).clamp(1, 100);
    let (cursor_ts, cursor_id) = match params
        .cursor
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            let (ts, id) = decode_cursor::<i64>(raw)?;
            (Some(ts), Some(id))
        }
        None => (None, None),
    };

    let account = sqlx::query_as!(
        WalletAccountRow,
        r#"
            SELECT id, cached_balance
            FROM accounts
            WHERE user_id = $1 AND account_type = $2
        "#,
        auth.user_id,
        AccountType::UserWallet as AccountType,
    )
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Wallet not found".into()))?;

    let mut entries = sqlx::query_as!(
        LedgerEntryItem,
        r#"
            SELECT
                id,
                transaction_id,
                amount,
                entry_type AS "entry_type: EntryType",
                reference_id,
                created_at
            FROM ledger_entries
            WHERE account_id = $1
              AND ($2::timestamptz IS NULL OR (created_at, id) < ($2, $3))
            ORDER BY created_at DESC, id DESC
            LIMIT $4
        "#,
        account.id,
        cursor_ts,
        cursor_id,
        limit + 1,
    )
    .fetch_all(&state.db)
    .await?;

    let has_more = entries.len() > limit as usize;
    if has_more {
        entries.truncate(limit as usize);
    }
    let next_cursor = if has_more {
        entries.last().map(|e| encode_cursor(e.created_at, e.id))
    } else {
        None
    };

    Ok(ApiResponse::ok(WalletResponse {
        account_id: account.id,
        balance: account.cached_balance,
        entries,
        next_cursor,
    }))
}

#[derive(Deserialize, Serialize, ToSchema)]
pub struct TransferRequest {
    to_user_id: Uuid,
    amount: i64,
}

#[derive(Serialize, ToSchema)]
pub struct TransferResponse {
    transaction_id: Uuid,
    from_account_id: Uuid,
    to_account_id: Uuid,
    amount: i64,
    balance_after: i64,
}

async fn execute_transfer_tx(
    db: &PgPool,
    sender_user_id: Uuid,
    recipient_user_id: Uuid,
    amount: i64,
    idem_key: Uuid,
    scoped_idem_key: &str,
) -> AppResult<(StatusCode, Json<ApiResponse<TransferResponse>>)> {
    let mut tx = db.begin().await?;

    // Shared per-user locks (users before accounts, everywhere) so neither side can be
    // deleted mid-transfer: a recipient deleted first is rejected, and a deletion that comes
    // second sees the credited balance and refuses.
    let active_users =
        lock_active_users_shared(&mut tx, &[sender_user_id, recipient_user_id]).await?;
    if !active_users.contains(&sender_user_id) {
        return Err(AppError::NotFound("Sender wallet not found".into()));
    }
    if !active_users.contains(&recipient_user_id) {
        return Err(AppError::NotFound("Recipient wallet not found".into()));
    }

    let accounts = sqlx::query_as!(
        AccountOwnerRow,
        r#"
            SELECT a.id, a.user_id AS "user_id!"
            FROM accounts a
            WHERE a.user_id = ANY($1)
              AND a.account_type = $2
        "#,
        &[sender_user_id, recipient_user_id][..],
        AccountType::UserWallet as AccountType,
    )
    .fetch_all(&mut *tx)
    .await?;

    let from_account_id = accounts
        .iter()
        .find(|a| a.user_id == sender_user_id)
        .map(|a| a.id)
        .ok_or_else(|| AppError::NotFound("Sender wallet not found".into()))?;
    let to_account_id = accounts
        .iter()
        .find(|a| a.user_id == recipient_user_id)
        .map(|a| a.id)
        .ok_or_else(|| AppError::NotFound("Recipient wallet not found".into()))?;

    let _ = sqlx::query!(
        r#"
            SELECT id
            FROM accounts
            WHERE id = ANY($1)
            ORDER BY id ASC
            FOR UPDATE
        "#,
        &[from_account_id, to_account_id][..],
    )
    .fetch_all(&mut *tx)
    .await?;

    let balance_after = sqlx::query_scalar!(
        r#"
            UPDATE accounts
            SET cached_balance = cached_balance - $1
            WHERE id = $2 AND cached_balance >= $1
            RETURNING cached_balance
        "#,
        amount,
        from_account_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::BadRequest("Insufficient wallet balance".into()))?;

    sqlx::query!(
        r#"
            UPDATE accounts
            SET cached_balance = cached_balance + $1
            WHERE id = $2
        "#,
        amount,
        to_account_id,
    )
    .execute(&mut *tx)
    .await?;

    let transaction_id = Uuid::new_v4();
    let reference_id = idem_key.to_string();
    sqlx::query!(
        r#"
            INSERT INTO ledger_entries (transaction_id, account_id, amount, entry_type, reference_id)
            VALUES
                ($1, $2, -$4::bigint, $5, $7),
                ($1, $3, $4::bigint, $6, $7)
        "#,
        transaction_id,
        from_account_id,
        to_account_id,
        amount,
        EntryType::TransferOut as EntryType,
        EntryType::TransferIn as EntryType,
        reference_id,
    )
    .execute(&mut *tx)
    .await?;

    let response = TransferResponse {
        transaction_id,
        from_account_id,
        to_account_id,
        amount,
        balance_after,
    };
    let (status_code, Json(envelope)) = ApiResponse::with_status(StatusCode::OK, "OK", response);
    let response_json = serde_json::to_value(&envelope)
        .map_err(|e| AppError::Internal(format!("Failed to serialize transfer response: {e}")))?;

    complete_idempotency_key(&mut tx, scoped_idem_key, status_code, &response_json).await?;
    tx.commit().await?;

    Ok((status_code, Json(envelope)))
}

#[utoipa::path(
    post,
    path = "/api/wallet/transfer",
    tag = "Wallet",
    params(
        ("Idempotency-Key" = Uuid, Header, description = "Unique UUID v4 per transfer attempt to prevent duplicate transfers")
    ),
    request_body = TransferRequest,
    responses(
        (status = 200, description = "Transfer completed (or replayed from idempotency cache)", body = ApiResponse<TransferResponse>),
        (status = 400, description = "Invalid amount, self-transfer, missing/invalid Idempotency-Key, or insufficient balance", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Sender or recipient wallet not found", body = ErrorResponse),
        (status = 409, description = "Transfer still processing or prior attempt failed", body = ErrorResponse),
        (status = 422, description = "Idempotency-Key reused with a different payload", body = ErrorResponse),
    )
)]
pub async fn transfer(
    State(state): State<AppState>,
    IdempotencyKey(idem_key): IdempotencyKey,
    auth: AuthUser,
    Json(payload): Json<TransferRequest>,
) -> AppResult<Response> {
    if payload.amount <= 0 {
        return Err(AppError::BadRequest(
            "Transfer amount must be greater than zero".into(),
        ));
    }

    if payload.to_user_id == auth.user_id {
        return Err(AppError::BadRequest(
            "Cannot transfer to your own wallet".into(),
        ));
    }

    let payload_hash = compute_payload_hash(&payload)?;
    let scoped_idem_key = format!("transfer:{}:{}", auth.user_id, idem_key);

    if let IdempotencyClaim::Replay(resp) = claim_idempotency_key(
        &state,
        &scoped_idem_key,
        auth.user_id,
        &payload_hash,
        "transfer",
        StatusCode::OK,
    )
    .await?
    {
        return Ok(resp);
    }

    let (status_code, json_body) = match execute_transfer_tx(
        &state.db,
        auth.user_id,
        payload.to_user_id,
        payload.amount,
        idem_key,
        &scoped_idem_key,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            mark_idempotency_failed(&state, &scoped_idem_key).await;
            return Err(err);
        }
    };

    clear_redis_idempotency_lock(&state.redis, &scoped_idem_key).await;
    Ok((status_code, json_body).into_response())
}

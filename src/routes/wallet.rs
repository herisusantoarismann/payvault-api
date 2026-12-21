use std::time::Duration;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
    routes::orders::checkout::{
        compute_payload_hash, mark_idempotency_failed, IdempotencyKey, IdempotencyRow,
        IdempotencyStatus,
    },
};

#[derive(Deserialize, IntoParams)]
pub struct WalletQuery {
    pub cursor: Option<String>,

    #[param(example = 20, minimum = 1, maximum = 100)]
    pub limit: Option<i64>,
}

#[derive(FromRow)]
struct WalletAccountRow {
    id: Uuid,
    cached_balance: i64,
}

#[derive(FromRow)]
struct AccountOwnerRow {
    id: Uuid,
    user_id: Uuid,
}

#[derive(Serialize, ToSchema, FromRow)]
pub struct LedgerEntryItem {
    id: i64,
    transaction_id: Uuid,
    amount: i64,
    entry_type: String,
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

fn encode_cursor(created_at: DateTime<Utc>, id: i64) -> String {
    hex::encode(format!("{}|{}", created_at.to_rfc3339(), id))
}

fn decode_cursor(raw: &str) -> AppResult<(DateTime<Utc>, i64)> {
    let invalid = || AppError::BadRequest("Invalid cursor format".into());
    let bytes = hex::decode(raw).map_err(|_| invalid())?;
    let text = String::from_utf8(bytes).map_err(|_| invalid())?;
    let (ts_str, id_str) = text.split_once('|').ok_or_else(invalid)?;
    let ts = DateTime::parse_from_rfc3339(ts_str)
        .map_err(|_| invalid())?
        .with_timezone(&Utc);
    let id = id_str.parse::<i64>().map_err(|_| invalid())?;
    Ok((ts, id))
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
    State(_state): State<AppState>,
    Query(params): Query<WalletQuery>,
    _auth: AuthUser,
) -> AppResult<Json<ApiResponse<WalletResponse>>> {
    let _limit = params.limit.unwrap_or(20).clamp(1, 100);
    let (_cursor_ts, _cursor_id) = match params
        .cursor
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            let (ts, id) = decode_cursor(raw)?;
            (Some(ts), Some(id))
        }
        None => (None, None),
    };

    let account = sqlx::query_as::<_, WalletAccountRow>(
        r#"
            SELECT id, cached_balance
            FROM accounts
            WHERE user_id = $1 AND account_type = 'USER_WALLET'
        "#,
    )
    .bind(_auth.user_id)
    .fetch_optional(&_state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Wallet not found".into()))?;

    let mut entries = sqlx::query_as::<_, LedgerEntryItem>(
        r#"
            SELECT id, transaction_id, amount, entry_type, reference_id, created_at
            FROM ledger_entries
            WHERE account_id = $1
            AND ($2::timestamptz IS NULL OR (created_at, id) < ($2, $3))
            ORDER BY created_at DESC, id DESC
            LIMIT $4
        "#,
    )
    .bind(account.id)
    .bind(_cursor_ts)
    .bind(_cursor_id)
    .bind(_limit + 1)
    .fetch_all(&_state.db)
    .await?;

    let has_more = entries.len() > _limit as usize;
    if has_more {
        entries.truncate(_limit as usize);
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

    let accounts = sqlx::query_as::<_, AccountOwnerRow>(
        r#"
            SELECT a.id, a.user_id
            FROM accounts a
            JOIN users u ON u.id = a.user_id
            WHERE a.user_id = ANY($1)
              AND a.account_type = 'USER_WALLET'
              AND u.deleted_at IS NULL
        "#,
    )
    .bind(&[sender_user_id, recipient_user_id][..])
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

    let _ = sqlx::query(
        r#"
            SELECT id
            FROM accounts
            WHERE id = ANY($1)
            ORDER BY id ASC
            FOR UPDATE
        "#,
    )
    .bind(&[from_account_id, to_account_id][..])
    .fetch_all(&mut *tx)
    .await?;

    let balance_after: i64 = sqlx::query_scalar(
        r#"
            UPDATE accounts
            SET cached_balance = cached_balance - $1
            WHERE id = $2 AND cached_balance >= $1
            RETURNING cached_balance
        "#,
    )
    .bind(amount)
    .bind(from_account_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::BadRequest("Insufficient wallet balance".into()))?;

    sqlx::query(
        r#"
            UPDATE accounts
            SET cached_balance = cached_balance + $1
            WHERE id = $2
        "#,
    )
    .bind(amount)
    .bind(to_account_id)
    .execute(&mut *tx)
    .await?;

    let transaction_id = Uuid::new_v4();
    let reference_id = idem_key.to_string();
    sqlx::query(
        r#"
            INSERT INTO ledger_entries (transaction_id, account_id, amount, entry_type, reference_id)
            VALUES
                ($1, $2, -$4, 'TRANSFER_OUT', $5),
                ($1, $3, $4, 'TRANSFER_IN', $5)
        "#,
    )
    .bind(transaction_id)
    .bind(from_account_id)
    .bind(to_account_id)
    .bind(amount)
    .bind(reference_id)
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

    sqlx::query(
        r#"
            UPDATE idempotency_keys
            SET status = 'COMPLETED', response_code = $1, response_body = $2
            WHERE key = $3
        "#,
    )
    .bind(status_code.as_u16() as i32)
    .bind(&response_json)
    .bind(scoped_idem_key)
    .execute(&mut *tx)
    .await?;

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
        .ok_or_else(|| AppError::Conflict("Please retry your transfer request".into()))?;

        if existing.payload_hash != payload_hash {
            return Err(AppError::UnprocessableEntity(
                "Idempotency-Key was already used with a different request payload".into(),
            ));
        }

        match existing.status {
            IdempotencyStatus::Processing => {
                return Err(AppError::Conflict(
                    "This transfer is still being processed, please wait".into(),
                ));
            }
            IdempotencyStatus::Completed => {
                let code = existing
                    .response_code
                    .and_then(|c| StatusCode::from_u16(c as u16).ok())
                    .unwrap_or(StatusCode::OK);
                let body = existing.response_body.unwrap_or(Value::Null);
                return Ok((code, Json(body)).into_response());
            }
            IdempotencyStatus::Failed => {
                return Err(AppError::Conflict(
                    "The previous transfer attempt failed, please retry with a new Idempotency-Key"
                        .into(),
                ));
            }
        }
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

    Ok((status_code, json_body).into_response())
}

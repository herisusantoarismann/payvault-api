use axum::{
    extract::{Query, State},
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::prelude::FromRow;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse},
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

use axum::{extract::State, http::HeaderName, response::AppendHeaders, Json};
use chrono::Utc;
use redis::AsyncCommands;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::{
    config::AppState,
    domain::{AccountType, TopupStatus},
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse, MessageResponse},
    routes::{auth::clear_auth_cookies, orders::OrderStatus},
};

/// Takes a shared lock on the given users' rows, returning the ids that are still active.
///
/// The `users` row is the per-user lock: account deletion holds it `FOR UPDATE` while it checks
/// for money in flight, and every flow that can move money towards a user (top-up, checkout,
/// transfer) holds it `FOR SHARE` for its whole transaction. So a deletion either waits for
/// those flows to commit and then sees them, or commits first and those flows see
/// `deleted_at` and stop. Shared locks never block each other.
pub async fn lock_active_users_shared(
    tx: &mut Transaction<'_, Postgres>,
    user_ids: &[Uuid],
) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar!(
        r#"
            SELECT id
            FROM users
            WHERE id = ANY($1) AND deleted_at IS NULL
            ORDER BY id ASC
            FOR SHARE
        "#,
        user_ids,
    )
    .fetch_all(&mut **tx)
    .await
}

struct OpenPaymentsRow {
    pending_topups: bool,
    open_orders: bool,
}

#[utoipa::path(
    delete,
    path = "/api/users/me",
    tag = "Users",
    responses(
        (status = 200, description = "Account Deleted", body = MessageResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Not Found", body = ErrorResponse),
        (status = 409, description = "Conflict", body = ErrorResponse),
    )
)]
pub async fn delete_user(
    State(state): State<AppState>,
    auth: AuthUser,
) -> AppResult<(
    AppendHeaders<[(HeaderName, String); 2]>,
    Json<MessageResponse>,
)> {
    let mut tx = state.db.begin().await?;

    // Exclusive per-user lock first (see `lock_active_users_shared`), then every check below
    // sees all money movements that committed before us, and none can start until we finish.
    let active = sqlx::query_scalar!(
        "SELECT id FROM users WHERE id = $1 AND deleted_at IS NULL FOR UPDATE",
        auth.user_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if active.is_none() {
        return Err(AppError::NotFound(
            "Account not found or already deleted".into(),
        ));
    }

    let balance = sqlx::query_scalar!(
        "SELECT cached_balance FROM accounts WHERE user_id = $1 AND account_type = $2 FOR UPDATE",
        auth.user_id,
        AccountType::UserWallet as AccountType,
    )
    .fetch_optional(&mut *tx)
    .await?;

    if balance.unwrap_or(0) > 0 {
        return Err(AppError::Conflict(
            "Please withdraw or spend your remaining wallet balance before deleting your account"
                .into(),
        ));
    };

    // A pending top-up or unpaid order can still be paid at the gateway; deleting now would
    // credit a wallet (or settle an order) that nobody can reach any more.
    let open = sqlx::query_as!(
        OpenPaymentsRow,
        r#"
            SELECT
                EXISTS (
                    SELECT 1 FROM wallet_topups WHERE user_id = $1 AND status = $2
                ) AS "pending_topups!",
                EXISTS (
                    SELECT 1 FROM orders WHERE user_id = $1 AND status IN ($3, $4)
                ) AS "open_orders!"
        "#,
        auth.user_id,
        TopupStatus::Pending as TopupStatus,
        OrderStatus::CreatingPayment as OrderStatus,
        OrderStatus::WaitingPayment as OrderStatus,
    )
    .fetch_one(&mut *tx)
    .await?;

    if open.pending_topups || open.open_orders {
        return Err(AppError::Conflict(
            "Please wait for pending top-ups and unpaid orders to finish (or cancel them) before deleting your account"
                .into(),
        ));
    }

    let result = sqlx::query!(
        r#"
        UPDATE users
        SET
            deleted_at = NOW(),
            email = 'deleted_' || id::text || '@deleted.local'
        WHERE id = $1
        AND deleted_at IS NULL
    "#,
        auth.user_id,
    )
    .execute(&mut *tx)
    .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound(
            "Account not found or already deleted".into(),
        ));
    }

    tx.commit().await?;

    let mut redis_conn = state.redis.clone();
    let now = Utc::now().timestamp() as usize;
    let remaining_ttl = auth.exp.saturating_sub(now);
    if remaining_ttl > 0 {
        let _: () = redis_conn
            .set_ex(format!("blacklist:{}", auth.jti), "1", remaining_ttl as u64)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?;
    }

    Ok((
        clear_auth_cookies(),
        ApiResponse::ok_message("Account deleted"),
    ))
}

use axum::{extract::State, http::HeaderName, response::AppendHeaders, Json};
use chrono::Utc;
use redis::AsyncCommands;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    response::{ApiResponse, ErrorResponse, MessageResponse},
    routes::auth::clear_auth_cookies,
};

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
    _auth: AuthUser,
) -> AppResult<(
    AppendHeaders<[(HeaderName, String); 2]>,
    Json<MessageResponse>,
)> {
    let mut tx = state.db.begin().await?;

    let balance: Option<i64> = sqlx::query_scalar(
        "SELECT cached_balance FROM accounts WHERE user_id = $1 AND account_type = 'USER_WALLET' FOR UPDATE",
    )
    .bind(_auth.user_id)
    .fetch_optional(&mut *tx)
    .await?;

    if balance.unwrap_or(0) > 0 {
        return Err(AppError::Conflict(
            "Please withdraw or spend your remaining wallet balance before deleting your account"
                .into(),
        ));
    };

    let result = sqlx::query(
        r#"
        UPDATE users
        SET
            deleted_at = NOW(),
            email = 'deleted_' || id::text || '@deleted.local'
        WHERE id = $1
        AND deleted_at IS NULL
    "#,
    )
    .bind(_auth.user_id)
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
    let remaining_ttl = _auth.exp.saturating_sub(now);
    if remaining_ttl > 0 {
        let _: () = redis_conn
            .set_ex(
                format!("blacklist:{}", _auth.jti),
                "1",
                remaining_ttl as u64,
            )
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?;
    }

    Ok((
        clear_auth_cookies(),
        ApiResponse::ok_message("Account deleted"),
    ))
}

use axum::{
    extract::State,
    http::{HeaderMap, HeaderName},
    response::AppendHeaders,
    Json,
};
use chrono::Utc;
use jsonwebtoken::{decode, DecodingKey, Validation};
use redis::AsyncCommands;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
    response::{ApiResponse, ErrorResponse, MessageResponse},
    routes::auth::{clear_auth_cookies, extract_cookie, Claims, RefreshClaims},
};

#[utoipa::path(
    post,
    path = "/api/auth/logout",
    tag = "Auth",
    responses(
        (status = 200, description = "Successfully logged out", body = MessageResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse)
    )
)]
pub async fn logout_user(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> AppResult<(
    AppendHeaders<[(HeaderName, String); 2]>,
    Json<MessageResponse>,
)> {
    let access_token = extract_cookie(&headers, "access_token")
        .ok_or_else(|| {
            AppError::Unauthorized("Authentication required: missing access token".into())
        })?;
    let refresh_token = extract_cookie(&headers, "refresh_token")
        .ok_or_else(|| {
            AppError::Unauthorized("Authentication required: missing refresh token".into())
        })?;

    let access_token_data = decode::<Claims>(
        &access_token,
        &DecodingKey::from_secret(state.jwt_access_secret.as_bytes()),
        &Validation::default(),
    )
    .map_err(|_| AppError::Unauthorized("Invalid or expired session token".into()))?;
    let refresh_token_data = decode::<RefreshClaims>(
        &refresh_token,
        &DecodingKey::from_secret(state.jwt_refresh_secret.as_bytes()),
        &Validation::default(),
    )
    .map_err(|_| AppError::Unauthorized("Invalid or expired session token".into()))?;

    let mut redis_conn = state.redis.clone();
    let now = Utc::now().timestamp() as usize;

    let remaining_ttl = access_token_data.claims.exp.saturating_sub(now);
    if remaining_ttl > 0 {
        let blacklist_key = format!("blacklist:{}", access_token_data.claims.jti);
        let _: () = redis_conn
            .set_ex(blacklist_key, "1", remaining_ttl as u64)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?;
    };

    let refresh_key = format!("refresh_family:{}", refresh_token_data.claims.family_id);
    let _: () = redis_conn
        .del(&refresh_key)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    let headers = clear_auth_cookies();

    Ok((headers, ApiResponse::ok_message("Logout successful")))
}

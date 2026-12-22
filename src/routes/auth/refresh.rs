use axum::{extract::State, http::HeaderMap, response::AppendHeaders, Json};
use chrono::Utc;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use redis::AsyncCommands;
use uuid::Uuid;

use super::{build_auth_cookies, extract_cookie, Claims, RefreshClaims};
use crate::{
    config::AppState,
    error::{AppError, AppResult},
    response::{ApiResponse, ErrorResponse, MessageResponse},
};

const ROTATE_REFRESH_LUA: &str = r#"
    local key = KEYS[1]
    local expected = ARGV[1]
    local replacement = ARGV[2]
    local ttl = tonumber(ARGV[3])

    local current = redis.call('GET', key)
    if not current then
        return 'NOT_FOUND'
    end
    if current ~= expected then
        redis.call('DEL', key)
        return 'REUSED'
    end
    redis.call('SET', key, replacement, 'EX', ttl)
    return 'OK'
"#;

#[utoipa::path(
    post,
    path = "/api/auth/refresh",
    tag = "Auth",
    responses(
        (status = 200, description = "Successfully refreshed token", body = MessageResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse)
    )
)]
pub async fn refresh_token(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> AppResult<(
    AppendHeaders<[(axum::http::HeaderName, String); 2]>,
    Json<MessageResponse>,
)> {
    let refresh_token = extract_cookie(&headers, "refresh_token")
        .ok_or_else(|| {
            AppError::Unauthorized("Refresh token is missing, please log in again".into())
        })?;

    let token_data = decode::<RefreshClaims>(
        &refresh_token,
        &DecodingKey::from_secret(state.jwt_refresh_secret.as_bytes()),
        &Validation::default(),
    )
    .map_err(|_| AppError::Unauthorized("Invalid or expired refresh token".into()))?;

    let redis_key = format!("refresh_family:{}", token_data.claims.family_id);
    let mut redis_conn = state.redis.clone();

    let user_active = sqlx::query("SELECT 1 FROM users WHERE id = $1 AND deleted_at IS NULL")
        .bind(token_data.claims.sub)
        .fetch_optional(&state.db)
        .await?;

    if user_active.is_none() {
        let _: () = redis_conn.del(&redis_key).await.unwrap_or(());
        return Err(AppError::Unauthorized(
            "Account is inactive or has been deleted".into(),
        ));
    }

    let now = Utc::now().timestamp() as usize;
    let new_refresh_jti = Uuid::new_v4();

    // Atomic compare-and-swap rotation in Redis prevents concurrent refresh replays.
    let status: String = redis::Script::new(ROTATE_REFRESH_LUA)
        .key(&redis_key)
        .arg(token_data.claims.jti.to_string())
        .arg(new_refresh_jti.to_string())
        .arg(604_800i64)
        .invoke_async(&mut redis_conn)
        .await?;

    match status.as_str() {
        "OK" => {}
        "REUSED" => {
            return Err(AppError::Unauthorized(
                "Refresh token reuse detected, session revoked".into(),
            ));
        }
        _ => {
            return Err(AppError::Unauthorized(
                "Session not found or expired, please log in again".into(),
            ));
        }
    }

    let access_token = encode(
        &Header::default(),
        &Claims {
            jti: Uuid::new_v4(),
            sub: token_data.claims.sub,
            exp: now + 900,
            iat: now,
        },
        &EncodingKey::from_secret(state.jwt_access_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(e.to_string()))?;

    let new_refresh_token = encode(
        &Header::default(),
        &RefreshClaims {
            jti: new_refresh_jti,
            sub: token_data.claims.sub,
            family_id: token_data.claims.family_id,
            exp: now + 604_800,
            iat: now,
        },
        &EncodingKey::from_secret(state.jwt_refresh_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(e.to_string()))?;

    let headers = build_auth_cookies(&access_token, &new_refresh_token);

    Ok((headers, ApiResponse::ok_message("Token refreshed")))
}

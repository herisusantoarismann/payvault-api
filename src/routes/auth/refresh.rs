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
    let stored_jti: Option<String> = redis_conn.get(&redis_key).await?;

    match stored_jti {
        Some(jti) if jti == token_data.claims.jti.to_string() => {}
        Some(_) => {
            let _: () = redis_conn.del(&redis_key).await.unwrap_or(());
            return Err(AppError::Unauthorized("Invalid refresh token".into()));
        }
        None => {
            return Err(AppError::Unauthorized(
                "Session not found or expired, please log in again".into(),
            ));
        }
    }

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

    let _: () = redis_conn
        .set_ex(&redis_key, new_refresh_jti.to_string(), 604_800)
        .await?;

    let headers = build_auth_cookies(&access_token, &new_refresh_token);

    Ok((headers, ApiResponse::ok_message("Token refreshed")))
}

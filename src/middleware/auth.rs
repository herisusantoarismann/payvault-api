use axum::{extract::FromRequestParts, http::request::Parts};
use jsonwebtoken::{decode, DecodingKey, Validation};
use redis::AsyncCommands;
use uuid::Uuid;

use crate::{
    config::AppState,
    error::AppError,
    routes::auth::{extract_cookie, Claims},
};

pub struct AuthUser {
    pub user_id: Uuid,
    pub jti: Uuid,
    pub exp: usize,
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let access_token = extract_cookie(&parts.headers, "access_token")
            .ok_or_else(|| {
                AppError::Unauthorized("Authentication required: missing access token".into())
            })?;

        let token_data = decode::<Claims>(
            &access_token,
            &DecodingKey::from_secret(state.jwt_access_secret.as_bytes()),
            &Validation::default(),
        )
        .map_err(|_| AppError::Unauthorized("Invalid or expired access token".into()))?;

        let mut redis_conn = state.redis.clone();
        let blacklist_key = format!("blacklist:{}", token_data.claims.jti);
        let blacklisted = match tokio::time::timeout(
            std::time::Duration::from_millis(250),
            redis_conn.exists::<_, bool>(&blacklist_key),
        )
        .await
        {
            Ok(Ok(exists)) => exists,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "Redis blacklist check failed (fail-open)");
                false
            }
            Err(_) => {
                tracing::warn!("Redis blacklist check timed out (fail-open)");
                false
            }
        };
        if blacklisted {
            return Err(AppError::Unauthorized(
                "This session has been revoked, please log in again".into(),
            ));
        }

        Ok(Self {
            user_id: token_data.claims.sub,
            jti: token_data.claims.jti,
            exp: token_data.claims.exp,
        })
    }
}

pub struct AdminUser {
    pub user_id: Uuid,
    pub jti: Uuid,
    pub exp: usize,
}

impl FromRequestParts<AppState> for AdminUser {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let auth = AuthUser::from_request_parts(parts, state).await?;

        let role: Option<String> =
            sqlx::query_scalar("SELECT role FROM users WHERE id = $1 AND deleted_at IS NULL")
                .bind(auth.user_id)
                .fetch_optional(&state.db)
                .await?;

        match role.as_deref() {
            Some("ADMIN") => Ok(Self {
                user_id: auth.user_id,
                jti: auth.jti,
                exp: auth.exp,
            }),
            Some(_) => Err(AppError::Forbidden(
                "Access denied: admin privileges required".into(),
            )),
            None => Err(AppError::Unauthorized(
                "Account is inactive or has been deleted".into(),
            )),
        }
    }
}

use argon2::{Argon2, PasswordHash, PasswordVerifier};
use axum::{extract::State, response::AppendHeaders, Json};
use chrono::{Duration, Utc};
use jsonwebtoken::{encode, EncodingKey, Header};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;
use validator::Validate;

use super::{build_auth_cookies, AccountResponse, Claims, RefreshClaims};
use crate::{
    config::AppState,
    error::{AppError, AppResult},
    middleware::rate_limit::check_rate_limit,
    response::{ApiResponse, ErrorResponse},
};

#[derive(Deserialize, ToSchema, Validate)]
pub struct UserLoginRequest {
    #[validate(email(message = "Format email tidak valid"))]
    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[validate(length(
        min = 8,
        max = 128,
        message = "Password harus antara 8 sampai 128 karakter"
    ))]
    #[schema(example = "JohnDoe123!")]
    pub password: String,
}

#[derive(FromRow)]
struct UserLoginRow {
    id: Uuid,
    email: String,
    role: String,
    password_hash: String,
    account_id: Uuid,
    cached_balance: i64,
}

#[derive(Serialize, ToSchema)]
pub struct UserLoginResponse {
    pub id: Uuid,

    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[schema(example = "USER")]
    pub role: String,

    pub account: AccountResponse,
}

#[utoipa::path(
    post,
    path = "/api/auth/login",
    tag = "Login User",
    request_body = UserLoginRequest,
    responses(
        (status = 200, description = "Successfully Login", body = ApiResponse<UserLoginResponse>),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 429, description = "Too Many Requests", body = ErrorResponse)
    )
)]
pub async fn login_user(
    State(state): State<AppState>,
    Json(payload): Json<UserLoginRequest>,
) -> AppResult<(
    AppendHeaders<[(axum::http::HeaderName, String); 2]>,
    Json<ApiResponse<UserLoginResponse>>,
)> {
    payload
        .validate()
        .map_err(|e| AppError::BadRequest(e.to_string()))?;

    let lowercase_email = payload.email.trim().to_lowercase();

    check_rate_limit(
        &state.redis,
        &format!("rate_limit:login:{lowercase_email}"),
        5,
        60_000,
    )
    .await?;

    let user = sqlx::query_as::<_, UserLoginRow>(
        r#"
            SELECT
                u.id,
                u.email,
                u.password_hash,
                u.role,
                a.id AS account_id,
                a.cached_balance
            FROM users u
            JOIN accounts a
              ON a.user_id = u.id
             AND a.account_type = 'USER_WALLET'
            WHERE u.email = $1
              AND u.deleted_at IS NULL
        "#,
    )
    .bind(lowercase_email)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::Unauthorized("Email atau password salah".into()))?;

    let password_hash = user.password_hash;
    let password_input = payload.password;
    tokio::task::spawn_blocking(move || {
        let parsed_hash = PasswordHash::new(&password_hash)
            .map_err(|_| AppError::Internal("Format password rusak".into()))?;
        Argon2::default()
            .verify_password(password_input.as_bytes(), &parsed_hash)
            .map_err(|_| AppError::Unauthorized("Email atau password salah".into()))
    })
    .await
    .map_err(|e| AppError::Internal(format!("Verify task failed: {e}")))??;

    let now = Utc::now();
    let exp_access_token = (now + Duration::minutes(15)).timestamp() as usize;
    let exp_refresh_token = (now + Duration::days(7)).timestamp() as usize;
    let family_id = Uuid::new_v4();

    let claims_access_token = Claims {
        jti: Uuid::new_v4(),
        sub: user.id,
        exp: exp_access_token,
        iat: now.timestamp() as usize,
    };

    let claims_refresh_token = RefreshClaims {
        jti: Uuid::new_v4(),
        sub: user.id,
        family_id,
        exp: exp_refresh_token,
        iat: now.timestamp() as usize,
    };

    let access_token = encode(
        &Header::default(),
        &claims_access_token,
        &EncodingKey::from_secret(state.jwt_access_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(e.to_string()))?;

    let refresh_token = encode(
        &Header::default(),
        &claims_refresh_token,
        &EncodingKey::from_secret(state.jwt_refresh_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(e.to_string()))?;

    let mut redis_conn = state.redis.clone();
    let _: () = redis_conn
        .set_ex(
            format!("refresh_family:{family_id}"),
            claims_refresh_token.jti.to_string(),
            604_800,
        )
        .await?;

    let headers = build_auth_cookies(&access_token, &refresh_token);

    Ok((
        headers,
        ApiResponse::ok(UserLoginResponse {
            id: user.id,
            email: user.email,
            role: user.role,
            account: AccountResponse {
                id: user.account_id,
                balance: user.cached_balance,
            },
        }),
    ))
}

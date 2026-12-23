use std::{net::SocketAddr, sync::LazyLock};

use argon2::{
    password_hash::{rand_core::OsRng, PasswordHasher, SaltString},
    Argon2, PasswordHash, PasswordVerifier,
};
use axum::{
    extract::{ConnectInfo, State},
    http::HeaderMap,
    response::AppendHeaders,
    Extension, Json,
};
use chrono::Utc;
use jsonwebtoken::{encode, EncodingKey, Header};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;
use validator::Validate;

use super::{
    build_auth_cookies, AccountResponse, Claims, RefreshClaims, ACCESS_TTL_SECS, REFRESH_TTL_SECS,
};
use crate::{
    config::AppState,
    domain::{AccountType, UserRole},
    error::{AppError, AppResult},
    middleware::rate_limit::{check_rate_limit, extract_client_ip},
    response::{ApiResponse, ErrorResponse},
};

static DUMMY_PASSWORD_HASH: LazyLock<String> = LazyLock::new(|| {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(b"dummy-timing-equalizer-password", &salt)
        .expect("dummy argon2 hash generation should succeed")
        .to_string()
});

#[derive(Deserialize, ToSchema, Validate)]
pub struct UserLoginRequest {
    #[validate(email(message = "Please enter a valid email address"))]
    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[validate(length(
        min = 8,
        max = 128,
        message = "Password must be between 8 and 128 characters"
    ))]
    #[schema(example = "JohnDoe123!")]
    pub password: String,
}

struct UserLoginRow {
    id: Uuid,
    email: String,
    role: UserRole,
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
    pub role: UserRole,

    pub account: AccountResponse,
}

#[utoipa::path(
    post,
    path = "/api/auth/login",
    tag = "Auth",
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
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(payload): Json<UserLoginRequest>,
) -> AppResult<(
    AppendHeaders<[(axum::http::HeaderName, String); 2]>,
    Json<ApiResponse<UserLoginResponse>>,
)> {
    payload.validate()?;

    let client_ip = extract_client_ip(
        &headers,
        connect_info.as_ref(),
        &state.config.trusted_proxies,
    );
    check_rate_limit(
        &state.redis,
        &format!("rate_limit:login:ip:{client_ip}"),
        20,
        60_000,
    )
    .await?;

    let lowercase_email = payload.email.trim().to_lowercase();
    check_rate_limit(
        &state.redis,
        &format!("rate_limit:login:{lowercase_email}"),
        5,
        60_000,
    )
    .await?;

    let user = sqlx::query_as!(
        UserLoginRow,
        r#"
            SELECT
                u.id,
                u.email,
                u.password_hash,
                u.role AS "role: UserRole",
                a.id AS account_id,
                a.cached_balance
            FROM users u
            JOIN accounts a
              ON a.user_id = u.id
             AND a.account_type = $2
            WHERE u.email = $1
              AND u.deleted_at IS NULL
        "#,
        lowercase_email,
        AccountType::UserWallet as AccountType,
    )
    .fetch_optional(&state.db)
    .await?;

    let password_input = payload.password;
    let (password_hash, user_found) = match &user {
        Some(u) => (u.password_hash.clone(), true),
        None => (DUMMY_PASSWORD_HASH.clone(), false),
    };

    tokio::task::spawn_blocking(move || {
        let parsed_hash = PasswordHash::new(&password_hash)
            .map_err(|_| AppError::Internal("Corrupted password hash format".into()))?;
        Argon2::default()
            .verify_password(password_input.as_bytes(), &parsed_hash)
            .map_err(|_| AppError::Unauthorized("Invalid email or password".into()))
    })
    .await
    .map_err(|e| AppError::Internal(format!("Verify task failed: {e}")))??;

    let user = match user {
        Some(u) if user_found => u,
        _ => return Err(AppError::Unauthorized("Invalid email or password".into())),
    };

    let now = Utc::now().timestamp() as usize;
    let exp_access_token = now + ACCESS_TTL_SECS;
    let exp_refresh_token = now + REFRESH_TTL_SECS;
    let family_id = Uuid::new_v4();

    let claims_access_token = Claims {
        jti: Uuid::new_v4(),
        sub: user.id,
        role: user.role,
        exp: exp_access_token,
        iat: now,
    };

    let claims_refresh_token = RefreshClaims {
        jti: Uuid::new_v4(),
        sub: user.id,
        family_id,
        exp: exp_refresh_token,
        iat: now,
    };

    let access_token = encode(
        &Header::default(),
        &claims_access_token,
        &EncodingKey::from_secret(state.config.jwt_access_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(e.to_string()))?;

    let refresh_token = encode(
        &Header::default(),
        &claims_refresh_token,
        &EncodingKey::from_secret(state.config.jwt_refresh_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(e.to_string()))?;

    let mut redis_conn = state.redis.clone();
    let _: () = redis_conn
        .set_ex(
            format!("refresh_family:{family_id}"),
            claims_refresh_token.jti.to_string(),
            REFRESH_TTL_SECS as u64,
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

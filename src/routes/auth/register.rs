use std::net::SocketAddr;

use argon2::{
    password_hash::{rand_core::OsRng, SaltString},
    Argon2, PasswordHasher,
};
use axum::{
    extract::{ConnectInfo, State},
    http::{HeaderMap, StatusCode},
    Extension, Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;
use validator::{Validate, ValidationError};

use super::AccountResponse;
use crate::{
    config::AppState,
    domain::AccountType,
    error::{AppError, AppResult},
    middleware::rate_limit::{check_rate_limit, extract_client_ip},
    response::{ApiResponse, ErrorResponse},
};

fn validate_password(password: &str) -> Result<(), ValidationError> {
    let ok = password.chars().any(|c| c.is_ascii_uppercase())
        && password.chars().any(|c| c.is_ascii_lowercase())
        && password.chars().any(|c| c.is_ascii_digit())
        && password.chars().any(|c| !c.is_ascii_alphanumeric());

    if ok {
        Ok(())
    } else {
        let mut err = ValidationError::new("weak_password");
        err.message = Some(
            "Password must include uppercase, lowercase, a number, and a special character".into(),
        );
        Err(err)
    }
}

#[derive(Deserialize, ToSchema, Validate)]
pub struct UserRegisterRequest {
    #[validate(email(message = "Please enter a valid email address"))]
    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[validate(
        length(
            min = 8,
            max = 128,
            message = "Password must be between 8 and 128 characters"
        ),
        custom(function = "validate_password")
    )]
    #[schema(example = "JohnDoe123!")]
    pub password: String,
}

#[derive(Serialize, ToSchema)]
pub struct UserRegisterResponse {
    pub id: Uuid,

    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[schema(example = "2026-01-01T00:00:00Z")]
    pub created_at: DateTime<Utc>,

    pub account: AccountResponse,
}

#[derive(FromRow)]
struct UserRow {
    id: Uuid,
    email: String,
    created_at: DateTime<Utc>,
}

#[utoipa::path(
    post,
    path = "/api/auth/register",
    tag = "Auth",
    request_body = UserRegisterRequest,
    responses(
        (status = 201, description = "Successfully Register User", body = ApiResponse<UserRegisterResponse>),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 409, description = "Email already registered", body = ErrorResponse)
    )
)]
pub async fn register_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(payload): Json<UserRegisterRequest>,
) -> AppResult<(StatusCode, Json<ApiResponse<UserRegisterResponse>>)> {
    payload.validate()?;

    let client_ip = extract_client_ip(&headers, connect_info.as_ref());
    check_rate_limit(
        &state.redis,
        &format!("rate_limit:register:ip:{client_ip}"),
        10,
        60_000,
    )
    .await?;

    let lowercase_email = payload.email.trim().to_lowercase();

    let password_hash = tokio::task::spawn_blocking(move || {
        let salt = SaltString::generate(&mut OsRng);
        Argon2::default()
            .hash_password(payload.password.as_bytes(), salt.as_salt())
            .map(|hash| hash.to_string())
            .map_err(|e| AppError::Internal(e.to_string()))
    })
    .await
    .map_err(|e| AppError::Internal(format!("Hashing task failed: {e}")))??;

    let mut tx = state.db.begin().await?;

    // Create User
    let user = sqlx::query_as::<_, UserRow>(
        r#"
            INSERT INTO users (email, password_hash)
            VALUES ($1, $2)
            RETURNING id, email, created_at
        "#,
    )
    .bind(lowercase_email)
    .bind(password_hash)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| match e {
        sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505") => {
            AppError::Conflict("This email is already registered".to_string())
        }
        other => AppError::Database(other),
    })?;

    // Create User Wallet
    let user_account = sqlx::query_as::<_, AccountResponse>(
        r#"
            INSERT INTO accounts (user_id, account_type)
            VALUES ($1, $2)
            RETURNING id, cached_balance AS balance
        "#,
    )
    .bind(user.id)
    .bind(AccountType::UserWallet)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| match e {
        sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505") => {
            AppError::Conflict("User wallet already exists".to_string())
        }
        other => AppError::Database(other),
    })?;

    tx.commit().await?;

    Ok(ApiResponse::created(UserRegisterResponse {
        id: user.id,
        email: user.email,
        created_at: user.created_at,
        account: user_account,
    }))
}

use argon2::{
    password_hash::{rand_core::OsRng, SaltString},
    Argon2, PasswordHasher,
};
use axum::{extract::State, http::StatusCode, Json};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;
use validator::{Validate, ValidationError};

use crate::{
    config::AppState,
    error::{AppError, AppResult},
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
        err.message =
            Some("Password harus terdiri dari huruf besar, kecil, angka dan simbol".into());
        Err(err)
    }
}

#[derive(Deserialize, ToSchema, Validate)]
pub struct UserRegisterRequest {
    #[validate(email(message = "Format tidak valid"))]
    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[validate(
        length(min = 8, max = 128, message = "Password minimal 8 karakter"),
        custom(function = "validate_password")
    )]
    #[schema(example = "JohnDoe123!")]
    pub password: String,
}

#[derive(Serialize, ToSchema, FromRow)]
pub struct UserRegisterResponse {
    pub id: Uuid,

    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[schema(example = "2026-01-01T00:00:00Z")]
    pub created_at: DateTime<Utc>,

    #[schema(example = json!({
        "id": "1231231231",
        "cached_balance": 0
    }))]
    pub account: AccountResponse,
}

#[derive(FromRow)]
struct UserRow {
    id: Uuid,
    email: String,
    created_at: DateTime<Utc>,
}

#[derive(Serialize, ToSchema, FromRow)]
pub struct AccountResponse {
    pub id: Uuid,

    cached_balance: i64,
}

#[utoipa::path(
    post,
    path = "/api/auth/register",
    tag = "Register User",
    request_body = UserRegisterRequest,
    responses(
        (status = 201, description = "Successfully Register User",  body = ApiResponse<UserRegisterResponse>),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 409, description = "Email already registered", body = ErrorResponse)
    )
)]
pub async fn register_user(
    State(state): State<AppState>,
    Json(payload): Json<UserRegisterRequest>,
) -> AppResult<(StatusCode, Json<ApiResponse<UserRegisterResponse>>)> {
    payload
        .validate()
        .map_err(|e| AppError::BadRequest(e.to_string()))?;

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
            AppError::Conflict("Email sudah terdaftar".to_string())
        }
        other => AppError::Database(other),
    })?;

    // Create User Wallet
    let user_account = sqlx::query_as::<_, AccountResponse>(
        r#"
            INSERT INTO accounts (user_id, account_type)
            VALUES ($1, $2)
            RETURNING id, cached_balance
        "#,
    )
    .bind(user.id)
    .bind("USER_WALLET")
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| match e {
        sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505") => {
            AppError::Conflict("User Wallet Sudah ada".to_string())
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

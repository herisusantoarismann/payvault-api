use argon2::{
    password_hash::{rand_core::OsRng, SaltString},
    Argon2, PasswordHash, PasswordHasher, PasswordVerifier,
};
use axum::{
    extract::State,
    http::{header, header::SET_COOKIE, HeaderMap, StatusCode},
    response::AppendHeaders,
    Json,
};
use chrono::{DateTime, Duration, Utc};
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;
use validator::{Validate, ValidationError};

use crate::middleware::rate_limit::check_rate_limit;
use crate::{
    config::AppState,
    error::{AppError, AppResult},
    response::{ApiResponse, ErrorResponse, MessageResponse},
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
        length(
            min = 8,
            max = 128,
            message = "Password harus antara 8 sampai 128 karakter"
        ),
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
        "balance": 0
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

    balance: i64,
}

#[derive(Deserialize, ToSchema, Validate)]
pub struct UserLoginRequest {
    #[validate(email(message = "Format email tidak valid"))]
    #[schema(example = "example@gmail.com")]
    email: String,

    #[validate(length(
        min = 8,
        max = 128,
        message = "Password harus antara 8 sampai 128 karakter"
    ))]
    #[schema(example = "JohnDoe123!")]
    password: String,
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

#[derive(Serialize, Deserialize)]
pub struct Claims {
    pub jti: Uuid,
    pub sub: Uuid,
    pub exp: usize,
    pub iat: usize,
}

#[derive(Serialize, ToSchema)]
pub struct UserLoginResponse {
    pub id: Uuid,

    #[schema(example = "example@gmail.com")]
    pub email: String,

    #[schema(example = "Role")]
    pub role: String,

    #[schema(example = json!({
        "id": "1231231231",
        "balance": 0
    }))]
    pub account: AccountResponse,
}

#[derive(Serialize, Deserialize)]
pub struct RefreshClaims {
    pub jti: Uuid,
    pub sub: Uuid,
    pub family_id: Uuid,
    pub exp: usize,
    pub iat: usize,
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
            RETURNING id, cached_balance AS balance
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

#[utoipa::path(
    post,
    path = "/api/auth/login",
    tag = "Login User",
    request_body = UserLoginRequest,
    responses(
        (status = 200, description = "Successfully Login",  body = ApiResponse<UserLoginResponse>),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 400, description = "Bad Request", body = ErrorResponse),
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
        "SELECT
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
      ",
    )
    .bind(lowercase_email)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::Unauthorized("Email atau password salah".into()))?;

    tokio::task::spawn_blocking(move || {
        let parsed_hash = PasswordHash::new(&user.password_hash)
            .map_err(|_| AppError::Internal("Format password rusak".into()))?;
        Argon2::default()
            .verify_password(payload.password.as_bytes(), &parsed_hash)
            .map_err(|_| AppError::Unauthorized("Email atau password salah".into()))
    })
    .await
    .map_err(|_| AppError::Unauthorized("Email atau password salah".into()))??;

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

    let access_cookie =
        format!("access_token={access_token}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=900");
    let refresh_cookie = format!(
        "refresh_token={refresh_token}; HttpOnly; Secure; SameSite=Lax; Path=/api/auth; Max-Age=604800"
    );
    let headers = AppendHeaders([(SET_COOKIE, access_cookie), (SET_COOKIE, refresh_cookie)]);

    let mut redis_conn = state.redis.clone();
    let _: () = redis_conn
        .set_ex(
            format!("refresh_family:{family_id}"),
            claims_refresh_token.jti.to_string(),
            604_800,
        )
        .await?;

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

#[utoipa::path(
    post,
    path = "/api/auth/refresh",
    tag = "Refresh Token",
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
    let cookie_header = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("Cookie tidak ditemukan".into()))?;

    let refresh_token = cookie_header
        .split(';')
        .find_map(|pair| {
            let (key, value) = pair.trim().split_once('=')?;
            if key == "refresh_token" {
                Some(value.to_string())
            } else {
                None
            }
        })
        .ok_or_else(|| AppError::Unauthorized("Refresh token tidak ditemukan".into()))?;

    let token_data = decode::<RefreshClaims>(
        &refresh_token,
        &DecodingKey::from_secret(state.jwt_refresh_secret.as_bytes()),
        &Validation::default(),
    )
    .map_err(|_| AppError::Unauthorized("Refresh token tidak valid atau expired".into()))?;

    let redis_key = format!("refresh_family:{}", token_data.claims.family_id);
    let mut redis_conn = state.redis.clone();
    let stored_jti: Option<String> = redis_conn.get(&redis_key).await?;
    match stored_jti {
        Some(jti) if jti == token_data.claims.jti.to_string() => {}
        Some(_) => {
            let _: () = redis_conn.del(&redis_key).await.unwrap_or(());
            return Err(AppError::Unauthorized("Refresh token tidak valid".into()));
        }
        None => {
            return Err(AppError::Unauthorized("Sesi tidak ditemukan".into()));
        }
    }

    let user_active = sqlx::query("SELECT 1 FROM users WHERE id = $1 AND deleted_at IS NULL")
        .bind(token_data.claims.sub)
        .fetch_optional(&state.db)
        .await?;
    if user_active.is_none() {
        let _: () = redis_conn.del(&redis_key).await.unwrap_or(());
        return Err(AppError::Unauthorized("User tidak aktif".into()));
    };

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

    let headers = AppendHeaders([
        (
            SET_COOKIE,
            format!("access_token={access_token}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=900"),
        ),
        (
            SET_COOKIE,
            format!("refresh_token={new_refresh_token}; HttpOnly; Secure; SameSite=Lax; Path=/api/auth; Max-Age=604800"),
        ),
    ]);

    Ok((headers, ApiResponse::ok_message("Token refreshed")))
}

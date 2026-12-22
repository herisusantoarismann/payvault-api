pub mod login;
pub mod logout;
pub mod refresh;
pub mod register;

pub use login::*;
pub use logout::*;
pub use refresh::*;
pub use register::*;

use crate::domain::UserRole;
use axum::{
    http::{header, header::SET_COOKIE, HeaderMap},
    response::AppendHeaders,
};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;

pub const ACCESS_TTL_SECS: usize = 900;
pub const REFRESH_TTL_SECS: usize = 604_800;

#[derive(Serialize, ToSchema, FromRow)]
pub struct AccountResponse {
    pub id: Uuid,
    pub balance: i64,
}

#[derive(Serialize, Deserialize)]
pub struct Claims {
    pub jti: Uuid,
    pub sub: Uuid,
    pub role: UserRole,
    pub exp: usize,
    pub iat: usize,
}

#[derive(Serialize, Deserialize)]
pub struct RefreshClaims {
    pub jti: Uuid,
    pub sub: Uuid,
    pub family_id: Uuid,
    pub exp: usize,
    pub iat: usize,
}

/// Extracts a cookie value by name from the `Cookie` request header.
pub fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let cookie_header = headers.get(header::COOKIE)?.to_str().ok()?;
    cookie_header.split(';').find_map(|pair| {
        let (key, value) = pair.trim().split_once('=')?;
        if key == name {
            Some(value.to_string())
        } else {
            None
        }
    })
}

/// Builds `Set-Cookie` headers for access (15m) and refresh (7d) HttpOnly cookies.
pub(crate) fn build_auth_cookies(
    access_token: &str,
    refresh_token: &str,
) -> AppendHeaders<[(axum::http::HeaderName, String); 2]> {
    let access_cookie = format!(
        "access_token={access_token}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age={ACCESS_TTL_SECS}"
    );
    let refresh_cookie = format!(
        "refresh_token={refresh_token}; HttpOnly; Secure; SameSite=Lax; Path=/api/auth; Max-Age={REFRESH_TTL_SECS}"
    );
    AppendHeaders([(SET_COOKIE, access_cookie), (SET_COOKIE, refresh_cookie)])
}

pub(crate) fn clear_auth_cookies() -> AppendHeaders<[(axum::http::HeaderName, String); 2]> {
    let access_cookie =
        "access_token=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0".to_string();
    let refresh_cookie =
        "refresh_token=; HttpOnly; Secure; SameSite=Lax; Path=/api/auth; Max-Age=0".to_string();
    AppendHeaders([(SET_COOKIE, access_cookie), (SET_COOKIE, refresh_cookie)])
}

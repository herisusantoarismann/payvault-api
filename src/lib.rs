pub mod config;
pub mod error;
pub mod middleware;
pub mod response;
pub mod routes;

use axum::{
    routing::{delete, get, post},
    Router,
};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::config::AppState;

/// OpenAPI specification generated from Axum route handlers and schemas.
#[derive(OpenApi)]
#[openapi(
    paths(routes::health::healthz, routes::health::readyz, routes::auth::register_user, routes::auth::login_user, routes::auth::refresh_token, routes::auth::logout_user, routes::users::delete_user),
    components(schemas(routes::health::HealthResponse, routes::health::ReadyResponse, routes::auth::UserRegisterRequest, routes::auth::UserRegisterResponse, routes::auth::AccountResponse, routes::auth::UserLoginRequest)),
    tags(
        (name = "Health", description = "Liveness probes"),
        (name = "Ready", description = "Readiness probes"),
        (name = "Auth", description = "Authentication & session management"),
        (name = "Users", description = "User account management")
    )
)]
pub struct ApiDoc;

/// Builds the main Axum application [`Router`] with API routes and Swagger UI.
pub fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(routes::health::healthz))
        .route("/readyz", get(routes::health::readyz))
        .route("/api/auth/register", post(routes::auth::register_user))
        .route("/api/auth/login", post(routes::auth::login_user))
        .route("/api/auth/refresh", post(routes::auth::refresh_token))
        .route("/api/auth/logout", post(routes::auth::logout_user))
        .route("/api/users/me", delete(routes::users::delete_user))
        .with_state(state)
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
}

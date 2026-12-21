pub mod config;
pub mod error;
pub mod infra;
pub mod middleware;
pub mod response;
pub mod routes;

use axum::{
    routing::{delete, get, patch, post},
    Router,
};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::config::AppState;

/// OpenAPI specification generated from Axum route handlers and schemas.
#[derive(OpenApi)]
#[openapi(
    paths(routes::health::healthz, routes::health::readyz, routes::auth::register_user, routes::auth::login_user, routes::auth::refresh_token, routes::auth::logout_user, routes::users::delete_user, routes::products::get_products, routes::products::update_product_price, routes::mock_gateway::mock_charge, routes::orders::checkout_products, routes::orders::list_orders, routes::orders::cancel_order, routes::orders::stream_order_status, routes::wallet::wallet, routes::wallet::transfer, routes::webhooks::payment_webhook),
    components(schemas(routes::health::HealthResponse, routes::health::ReadyResponse, routes::auth::UserRegisterRequest, routes::auth::UserRegisterResponse, routes::auth::AccountResponse, routes::auth::UserLoginRequest, routes::products::ProductItem, routes::products::ProductListResponse, routes::products::UpdateProductPriceRequest, routes::mock_gateway::MockChargeRequest, routes::mock_gateway::MockChargeResponse, routes::orders::OrderStatus, routes::orders::ProductCheckoutItem, routes::orders::ProductCheckoutRequest, routes::orders::ProductCheckoutItemResponse, routes::orders::ProductCheckoutResponse, routes::orders::OrderItemDetail, routes::orders::OrderListItem, routes::orders::OrderListResponse, routes::orders::CancelOrderResponse, routes::wallet::LedgerEntryItem, routes::wallet::WalletResponse, routes::wallet::TransferRequest, routes::wallet::TransferResponse, routes::webhooks::PaymentWebhookEvent, routes::webhooks::PaymentWebhookPayload)),
    tags(
        (name = "Health", description = "Liveness probes"),
        (name = "Ready", description = "Readiness probes"),
        (name = "Auth", description = "Authentication & session management"),
        (name = "Users", description = "User account management"),
        (name = "Products", description = "Product catalog & admin management"),
        (name = "Mock Gateway", description = "Simulated external payment gateway"),
        (name = "Orders", description = "Checkout & order management"),
        (name = "Wallet", description = "Wallet balance & immutable ledger history"),
        (name = "Webhooks", description = "Signed external payment gateway callbacks")
    )
)]
pub struct ApiDoc;

/// Builds the main Axum application [`Router`] with API routes and Swagger UI.
pub fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(routes::health::healthz))
        .route("/readyz", get(routes::health::readyz))
        // auth
        .route("/api/auth/register", post(routes::auth::register_user))
        .route("/api/auth/login", post(routes::auth::login_user))
        .route("/api/auth/refresh", post(routes::auth::refresh_token))
        .route("/api/auth/logout", post(routes::auth::logout_user))
        .route("/api/users/me", delete(routes::users::delete_user))
        // products
        .route("/api/products", get(routes::products::get_products))
        .route(
            "/api/admin/products/{id}",
            patch(routes::products::update_product_price),
        )
        // orders
        .route("/api/checkout", post(routes::orders::checkout_products))
        .route("/api/orders", get(routes::orders::list_orders))
        .route(
            "/api/orders/{id}/cancel",
            post(routes::orders::cancel_order),
        )
        .route(
            "/api/orders/{id}/stream",
            get(routes::orders::stream_order_status),
        )
        // wallet
        .route("/api/wallet", get(routes::wallet::wallet))
        .route("/api/wallet/transfer", post(routes::wallet::transfer))
        // webhooks
        .route(
            "/api/webhooks/payment",
            post(routes::webhooks::payment_webhook),
        )
        // mock external gateway
        .route(
            "/mock/gateway/charge",
            post(routes::mock_gateway::mock_charge),
        )
        .with_state(state)
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
}

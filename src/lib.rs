pub mod config;
pub mod domain;
pub mod error;
pub mod infra;
pub mod middleware;
pub mod response;
pub mod routes;
pub mod services;

use std::time::Duration;

use axum::{
    http::{header, HeaderName, HeaderValue, Method, Request, StatusCode},
    routing::{delete, get, patch, post},
    Router,
};
use tower_http::{cors::CorsLayer, timeout::TimeoutLayer, trace::TraceLayer};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::{
    config::AppState,
    middleware::request_id::{
        propagate_request_id_layer, request_id_from_req, set_request_id_layer,
    },
};

/// OpenAPI specification generated from Axum route handlers and schemas.
#[derive(OpenApi)]
#[openapi(
    paths(routes::health::healthz, routes::health::readyz, routes::auth::register_user, routes::auth::login_user, routes::auth::refresh_token, routes::auth::logout_user, routes::users::delete_user, routes::products::get_products, routes::products::update_product_price, routes::mock_gateway::mock_charge, routes::mock_gateway::mock_status, routes::orders::checkout_products, routes::orders::list_orders, routes::orders::cancel_order, routes::orders::stream_order_status, routes::wallet::wallet, routes::wallet::transfer, routes::topups::create_topup, routes::topups::get_topup, routes::webhooks::payment_webhook),
    components(schemas(domain::UserRole, domain::AccountType, domain::EntryType, domain::OutboxStatus, domain::OutboxTier, domain::TopupStatus, routes::health::HealthResponse, routes::health::ReadyResponse, routes::auth::UserRegisterRequest, routes::auth::UserRegisterResponse, routes::auth::AccountResponse, routes::auth::UserLoginRequest, routes::products::ProductItem, routes::products::ProductListResponse, routes::products::UpdateProductPriceRequest, routes::mock_gateway::MockChargeRequest, routes::mock_gateway::MockChargeResponse, routes::mock_gateway::MockStatusResponse, routes::orders::OrderStatus, routes::orders::ProductCheckoutItem, routes::orders::ProductCheckoutRequest, routes::orders::ProductCheckoutItemResponse, routes::orders::ProductCheckoutResponse, routes::orders::OrderItemDetail, routes::orders::OrderListItem, routes::orders::OrderListResponse, routes::orders::CancelOrderResponse, routes::wallet::LedgerEntryItem, routes::wallet::WalletResponse, routes::wallet::TransferRequest, routes::wallet::TransferResponse, routes::topups::TopupRequest, routes::topups::TopupResponse, routes::webhooks::PaymentWebhookEvent, routes::webhooks::PaymentWebhookPayload)),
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

/// Builds the main Axum application [`Router`] with API routes, middleware, and Swagger UI.
pub fn build_app(state: AppState) -> Router {
    let origin = state
        .config
        .allowed_origin
        .parse::<HeaderValue>()
        .unwrap_or_else(|_| HeaderValue::from_static("http://localhost:3000"));

    let cors = CorsLayer::new()
        .allow_origin(origin)
        .allow_credentials(true)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            header::IF_MATCH,
            header::IF_NONE_MATCH,
            HeaderName::from_static("idempotency-key"),
            HeaderName::from_static("x-signature"),
            HeaderName::from_static("x-request-id"),
        ])
        .expose_headers([header::ETAG, HeaderName::from_static("x-request-id")]);

    let enable_mock_gateway = state.config.enable_mock_gateway;

    // Standard HTTP routes get a 15-second request timeout.
    let mut api_routes = Router::new()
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
        // wallet
        .route("/api/wallet", get(routes::wallet::wallet))
        .route("/api/wallet/transfer", post(routes::wallet::transfer))
        .route("/api/wallet/topups", post(routes::topups::create_topup))
        .route("/api/wallet/topups/{id}", get(routes::topups::get_topup))
        // webhooks
        .route(
            "/api/webhooks/payment",
            post(routes::webhooks::payment_webhook),
        );

    if enable_mock_gateway {
        api_routes = api_routes
            .route(
                "/mock/gateway/charge",
                post(routes::mock_gateway::mock_charge),
            )
            .route(
                "/mock/gateway/status/{order_id}",
                get(routes::mock_gateway::mock_status),
            );
    }

    let api_routes = api_routes.layer(TimeoutLayer::with_status_code(
        StatusCode::REQUEST_TIMEOUT,
        Duration::from_secs(15),
    ));

    // SSE stream stays outside the 15s timeout so long-lived updates are not cut off.
    let sse_routes = Router::new().route(
        "/api/orders/{id}/stream",
        get(routes::orders::stream_order_status),
    );

    Router::new()
        .merge(api_routes)
        .merge(sse_routes)
        .with_state(state)
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
        .layer(propagate_request_id_layer())
        .layer(
            TraceLayer::new_for_http().make_span_with(|req: &Request<_>| {
                tracing::info_span!(
                    "http_request",
                    request_id = %request_id_from_req(req),
                    method = %req.method(),
                    uri = %req.uri().path(),
                )
            }),
        )
        .layer(set_request_id_layer())
        .layer(cors)
}

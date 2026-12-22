use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::config::AppState;
use axum::{extract::State, http::StatusCode, Json};
use serde::Serialize;
use tokio::time::timeout;
use utoipa::ToSchema;

/// Response payload for the liveness probe endpoint.
#[derive(Debug, Serialize, ToSchema)]
pub struct HealthResponse {
    /// Current liveness status of the service.
    #[schema(example = "alive")]
    pub status: &'static str,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ReadyResponse {
    #[schema(example = "Ready")]
    pub db: &'static str,

    #[schema(example = "Ready")]
    pub redis: &'static str,

    #[schema(example = false)]
    pub is_shutdown: bool,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NotReadyResponse {
    #[schema(example = "Down")]
    pub db: &'static str,

    #[schema(example = "Down")]
    pub redis: &'static str,

    #[schema(example = true)]
    pub is_shutdown: bool,
}

/// Liveness probe.
///
/// Always returns `200 OK` from memory without querying the database or Redis.
#[utoipa::path(
    get,
    path = "/healthz",
    tag = "Health",
    responses(
        (status = 200, description = "Service is alive", body = HealthResponse)
    )
)]
pub async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse { status: "alive" })
}

/// Readiness Probe
///
/// Return `200 OK` if DB, Redis, and service ready. Return `503 Service Unavailable` if DB or Redis or service not ready
#[utoipa::path(
    get,
    path = "/readyz",
    tag = "Ready",
    responses(
        (status = 200, description = "DB, Redis, and Service is Ready", body = ReadyResponse),
        (status = 503, description = "DB or Redis or Service not available", body = NotReadyResponse)
    )
)]
pub async fn readyz(State(state): State<AppState>) -> (StatusCode, Json<ReadyResponse>) {
    const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

    let is_shutting_down = state.is_shutting_down.load(Ordering::Relaxed);

    let mut redis_conn = state.redis.clone();
    let (db_res, redis_res) = tokio::join!(
        timeout(PROBE_TIMEOUT, async {
            sqlx::query!("SELECT 1 AS one").fetch_one(&state.db).await
        }),
        timeout(PROBE_TIMEOUT, async {
            redis::cmd("PING")
                .query_async::<String>(&mut redis_conn)
                .await
        }),
    );

    let db_ok = matches!(db_res, Ok(Ok(_)));
    let redis_ok = matches!(redis_res, Ok(Ok(_)));

    let status = if !is_shutting_down && db_ok && redis_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (
        status,
        Json(ReadyResponse {
            db: if db_ok { "Ready" } else { "Down" },
            redis: if redis_ok { "Ready" } else { "Down" },
            is_shutdown: is_shutting_down,
        }),
    )
}

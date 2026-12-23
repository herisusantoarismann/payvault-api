use axum::{extract::Path, Json};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::error::{AppError, AppResult};

#[derive(Deserialize, Serialize, ToSchema)]
pub struct MockStatusResponse {
    pub order_id: Uuid,
    /// Simulated status: "PAID", "EXPIRED", "FAILED", or "WAITING_PAYMENT".
    pub status: String,
}

#[utoipa::path(
    get,
    path = "/mock/gateway/status/{order_id}",
    tag = "Mock Gateway",
    params(
        ("order_id" = Uuid, Path, description = "Order ID to check at the mock payment gateway")
    ),
    responses(
        (status = 200, description = "Current order status at mock gateway", body = MockStatusResponse)
    )
)]
pub async fn mock_status(Path(order_id): Path<Uuid>) -> AppResult<Json<MockStatusResponse>> {
    let status = std::env::var("MOCK_GATEWAY_STATUS").unwrap_or_else(|_| "EXPIRED".to_string());
    Ok(Json(MockStatusResponse { order_id, status }))
}

#[derive(Deserialize, ToSchema)]
pub struct MockChargeRequest {
    /// Merchant reference: an order id or a wallet top-up id.
    #[serde(alias = "order_id")]
    pub reference_id: Uuid,
    pub amount: i64,
    /// Optional simulation mode: "ok" (default), "fail" (503), or "slow" (sleep 6s).
    pub mode: Option<String>,
}

#[derive(Deserialize, Serialize, ToSchema)]
pub struct MockChargeResponse {
    pub payment_url: String,
    pub gateway_ref: String,
}

/// Mock external payment gateway charge endpoint for local checkout & circuit breaker testing.
#[utoipa::path(
    post,
    path = "/mock/gateway/charge",
    tag = "Mock Gateway",
    request_body = MockChargeRequest,
    responses(
        (status = 200, description = "Payment link created", body = MockChargeResponse),
        (status = 503, description = "Simulated payment gateway failure")
    )
)]
pub async fn mock_charge(
    Json(payload): Json<MockChargeRequest>,
) -> AppResult<Json<MockChargeResponse>> {
    let mode = payload
        .mode
        .or_else(|| std::env::var("MOCK_GATEWAY_MODE").ok())
        .unwrap_or_else(|| "ok".to_string());

    match mode.as_str() {
        "fail" => {
            return Err(AppError::ServiceUnavailable(
                "Mock payment gateway error".to_string(),
            ));
        }
        "slow" => {
            tokio::time::sleep(Duration::from_secs(6)).await;
        }
        _ => {}
    }

    if payload.amount <= 0 {
        return Err(AppError::BadRequest(
            "Amount must be greater than zero".to_string(),
        ));
    }

    Ok(Json(MockChargeResponse {
        payment_url: format!(
            "https://mock-pay.payvault.local/pay/{}",
            payload.reference_id
        ),
        gateway_ref: format!("MOCK-{}", Uuid::new_v4()),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    #[tokio::test]
    async fn mock_charge_returns_payment_url_by_default() {
        let order_id = Uuid::new_v4();
        let res = mock_charge(Json(MockChargeRequest {
            reference_id: order_id,
            amount: 50_000,
            mode: None,
        }))
        .await
        .expect("default mode should succeed");

        assert_eq!(
            res.0.payment_url,
            format!("https://mock-pay.payvault.local/pay/{order_id}")
        );
        assert!(res.0.gateway_ref.starts_with("MOCK-"));
    }

    #[tokio::test]
    async fn mock_charge_returns_503_in_fail_mode() {
        let err = mock_charge(Json(MockChargeRequest {
            reference_id: Uuid::new_v4(),
            amount: 50_000,
            mode: Some("fail".to_string()),
        }))
        .await
        .err()
        .expect("fail mode should return error");

        assert_eq!(
            err.into_response().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}

use uuid::Uuid;

use crate::{config::AppState, error::AppError, routes::mock_gateway::MockChargeResponse};

/// How a charge attempt ended, from the caller's point of view.
pub enum GatewayOutcome {
    /// The gateway created a payment link.
    Accepted(MockChargeResponse),
    /// The gateway definitely did not create a charge (4xx, connection refused, breaker open);
    /// the caller may compensate immediately.
    DefiniteReject(AppError),
    /// The charge may or may not exist (timeout, 5xx, bad body); do not compensate blindly.
    Ambiguous(AppError),
}

/// Asks the payment gateway for a payment link for `reference_id` (an order or a top-up),
/// through the shared circuit breaker.
pub async fn charge_gateway(state: &AppState, reference_id: Uuid, amount: i64) -> GatewayOutcome {
    let http_client = state.http.clone();
    let gw_url = state.config.payment_gateway_url.clone();

    let result = state
        .gateway_cb
        .call_classified(
            || async move {
                let resp = match http_client
                    .post(&gw_url)
                    .json(&serde_json::json!({
                        "reference_id": reference_id,
                        "amount": amount,
                    }))
                    .send()
                    .await
                {
                    Ok(resp) => resp,
                    Err(e) => {
                        tracing::warn!(error = %e, reference_id = %reference_id, is_timeout = e.is_timeout(), "Payment gateway request failed");
                        let err = AppError::ServiceUnavailable(
                            "Payment gateway is currently unreachable, please try again shortly"
                                .into(),
                        );
                        return if e.is_connect() {
                            GatewayOutcome::DefiniteReject(err)
                        } else {
                            GatewayOutcome::Ambiguous(err)
                        };
                    }
                };

                if resp.status().is_client_error() {
                    tracing::warn!(status = %resp.status(), reference_id = %reference_id, "Payment gateway rejected charge request (4xx)");
                    return GatewayOutcome::DefiniteReject(AppError::BadRequest(
                        "Payment gateway rejected the payment request".into(),
                    ));
                }

                if !resp.status().is_success() {
                    tracing::warn!(status = %resp.status(), reference_id = %reference_id, "Payment gateway returned error status");
                    return GatewayOutcome::Ambiguous(AppError::ServiceUnavailable(
                        "Payment gateway returned an error, please try again shortly".into(),
                    ));
                }

                match resp.json::<MockChargeResponse>().await {
                    Ok(body) => GatewayOutcome::Accepted(body),
                    Err(e) => GatewayOutcome::Ambiguous(AppError::Internal(format!(
                        "Invalid gateway response: {e}"
                    ))),
                }
            },
            |outcome| match outcome {
                GatewayOutcome::Accepted(_) => false,
                GatewayOutcome::DefiniteReject(err) | GatewayOutcome::Ambiguous(err) => {
                    matches!(err, AppError::ServiceUnavailable(_) | AppError::Internal(_))
                }
            },
        )
        .await;

    match result {
        Ok(outcome) => outcome,
        Err(open_err) => GatewayOutcome::DefiniteReject(open_err),
    }
}

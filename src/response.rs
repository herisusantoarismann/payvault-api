use axum::{http::StatusCode, Json};
use serde::Serialize;
use utoipa::ToSchema;

/// Standard envelope for successful JSON API responses.
#[derive(Debug, Serialize, ToSchema)]
pub struct ApiResponse<T> {
    /// Indicates whether the request succeeded.
    #[schema(example = true)]
    pub success: bool,

    /// Human-readable summary message.
    #[schema(example = "OK")]
    pub message: String,

    /// Response payload (omitted when `None`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
}

impl<T: Serialize> ApiResponse<T> {
    /// Returns `200 OK` with `"OK"` message and payload.
    pub fn ok(data: T) -> Json<Self> {
        Json(Self {
            success: true,
            message: "OK".to_string(),
            data: Some(data),
        })
    }

    /// Returns `200 OK` with a custom message and payload.
    pub fn ok_with_message(message: impl Into<String>, data: T) -> Json<Self> {
        Json(Self {
            success: true,
            message: message.into(),
            data: Some(data),
        })
    }

    /// Returns `201 Created` with a payload.
    pub fn created(data: T) -> (StatusCode, Json<Self>) {
        Self::with_status(StatusCode::CREATED, "Created", data)
    }

    /// Returns a custom HTTP status code with message and payload.
    pub fn with_status(
        status: StatusCode,
        message: impl Into<String>,
        data: T,
    ) -> (StatusCode, Json<Self>) {
        (
            status,
            Json(Self {
                success: status.is_success(),
                message: message.into(),
                data: Some(data),
            }),
        )
    }
}

/// Standard envelope for message-only JSON responses (no `data` field).
#[derive(Debug, Serialize, ToSchema)]
pub struct MessageResponse {
    /// Indicates whether the request succeeded.
    #[schema(example = true)]
    pub success: bool,

    /// Human-readable summary message.
    #[schema(example = "OK")]
    pub message: String,
}

impl ApiResponse<()> {
    /// Returns `200 OK` with only a message (no `data` field).
    pub fn ok_message(message: impl Into<String>) -> Json<MessageResponse> {
        Json(MessageResponse {
            success: true,
            message: message.into(),
        })
    }

    /// Returns a custom status code with only a message (no `data` field).
    pub fn message(
        status: StatusCode,
        message: impl Into<String>,
    ) -> (StatusCode, Json<MessageResponse>) {
        (
            status,
            Json(MessageResponse {
                success: status.is_success(),
                message: message.into(),
            }),
        )
    }
}

/// Machine-readable error details inside [`ErrorResponse`].
#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorDetail {
    /// Stable error code for client handling.
    #[schema(example = "BAD_REQUEST")]
    pub code: &'static str,

    /// Human-readable error explanation.
    #[schema(example = "Invalid request payload")]
    pub message: String,
}

/// Standard envelope for JSON error responses.
#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorResponse {
    /// Always `false` for error responses.
    #[schema(example = false)]
    pub success: bool,

    /// Structured error information.
    pub error: ErrorDetail,
}

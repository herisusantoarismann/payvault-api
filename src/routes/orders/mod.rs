pub mod cancel;
pub mod checkout;
pub mod list;
pub mod stream;

pub use cancel::*;
pub use checkout::*;
pub use list::*;
pub use stream::*;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::error::{AppError, AppResult};

/// Lifecycle status of an order in `orders.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderStatus {
    CreatingPayment,
    WaitingPayment,
    Paid,
    Failed,
    Cancelled,
    Expired,
}

fn encode_cursor(created_at: DateTime<Utc>, id: Uuid) -> String {
    hex::encode(format!("{}|{}", created_at.to_rfc3339(), id))
}

fn decode_cursor(raw: &str) -> AppResult<(DateTime<Utc>, Uuid)> {
    let bytes =
        hex::decode(raw).map_err(|_| AppError::BadRequest("Invalid cursor format".into()))?;
    let text = String::from_utf8(bytes)
        .map_err(|_| AppError::BadRequest("Invalid cursor format".into()))?;
    let (ts_str, id_str) = text
        .split_once('|')
        .ok_or_else(|| AppError::BadRequest("Invalid cursor format".into()))?;
    let ts = DateTime::parse_from_rfc3339(ts_str)
        .map_err(|_| AppError::BadRequest("Invalid cursor format".into()))?
        .with_timezone(&Utc);
    let id = Uuid::parse_str(id_str)
        .map_err(|_| AppError::BadRequest("Invalid cursor format".into()))?;
    Ok((ts, id))
}

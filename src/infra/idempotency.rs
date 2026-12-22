use std::time::Duration;

use axum::{
    extract::FromRequestParts,
    http::{request::Parts, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    config::AppState,
    error::{AppError, AppResult},
};

const REDIS_IDEM_TIMEOUT: Duration = Duration::from_millis(250);
const REDIS_LOCK_TTL_SECS: u64 = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdempotencyStatus {
    Processing,
    Completed,
    Failed,
}

struct IdempotencyRow {
    payload_hash: String,
    status: IdempotencyStatus,
    response_code: Option<i32>,
    response_body: Option<Value>,
}

pub struct IdempotencyKey(pub Uuid);

impl<S: Send + Sync> FromRequestParts<S> for IdempotencyKey {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let key = extract_idempotency_key(&parts.headers)?;
        Ok(Self(key))
    }
}

pub enum IdempotencyClaim {
    Acquired,
    Replay(Response),
}

pub fn extract_idempotency_key(headers: &HeaderMap) -> AppResult<Uuid> {
    let raw = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("Missing required Idempotency-Key header".into()))?;

    Uuid::parse_str(raw)
        .map_err(|_| AppError::BadRequest("Idempotency-Key must be a valid UUID".into()))
}

pub fn compute_payload_hash<T: Serialize>(data: &T) -> AppResult<String> {
    let json_bytes = serde_json::to_vec(data)
        .map_err(|e| AppError::Internal(format!("Failed to serialize payload: {e}")))?;
    let hash_bytes = Sha256::digest(&json_bytes);
    Ok(hex::encode(hash_bytes))
}

pub async fn claim_idempotency_key(
    state: &AppState,
    scoped_key: &str,
    user_id: Uuid,
    payload_hash: &str,
    action_label: &str,
    default_replay_status: StatusCode,
) -> AppResult<IdempotencyClaim> {
    let mut redis_conn = state.redis.clone();
    let lock_res = tokio::time::timeout(
        REDIS_IDEM_TIMEOUT,
        redis::cmd("SET")
            .arg(format!("idem:{scoped_key}"))
            .arg("PROCESSING")
            .arg("NX")
            .arg("EX")
            .arg(REDIS_LOCK_TTL_SECS)
            .query_async::<Option<String>>(&mut redis_conn),
    )
    .await;

    match lock_res {
        Ok(Ok(Some(_))) => {}
        Ok(Ok(None)) => {
            if let Some(claim) = check_existing_idempotency(
                state,
                scoped_key,
                payload_hash,
                action_label,
                default_replay_status,
            )
            .await?
            {
                return Ok(claim);
            }
            return Err(AppError::Conflict(format!(
                "This {action_label} is still being processed, please wait"
            )));
        }
        Ok(Err(err)) => {
            tracing::warn!(
                error = %err,
                key = %scoped_key,
                "Redis unavailable during SET idempotency lock, continuing with Postgres"
            );
        }
        Err(_) => {
            tracing::warn!(
                key = %scoped_key,
                "Redis timed out during SET idempotency lock, continuing with Postgres"
            );
        }
    }

    let inserted = sqlx::query_scalar!(
        r#"
            INSERT INTO idempotency_keys (key, user_id, payload_hash, status, expires_at, created_at)
            VALUES ($1, $2, $3, $4, NOW() + INTERVAL '24 hours', NOW())
            ON CONFLICT (key) DO UPDATE
                SET user_id = EXCLUDED.user_id,
                    payload_hash = EXCLUDED.payload_hash,
                    status = EXCLUDED.status,
                    response_code = NULL,
                    response_body = NULL,
                    order_id = NULL,
                    created_at = NOW(),
                    expires_at = NOW() + INTERVAL '24 hours'
            WHERE idempotency_keys.expires_at <= NOW()
            RETURNING key
        "#,
        scoped_key,
        user_id,
        payload_hash,
        IdempotencyStatus::Processing as IdempotencyStatus,
    )
    .fetch_optional(&state.db)
    .await?;

    if inserted.is_some() {
        return Ok(IdempotencyClaim::Acquired);
    }

    match check_existing_idempotency(
        state,
        scoped_key,
        payload_hash,
        action_label,
        default_replay_status,
    )
    .await?
    {
        Some(claim) => Ok(claim),
        None => Err(AppError::Conflict(format!(
            "Please retry your {action_label} request"
        ))),
    }
}

async fn check_existing_idempotency(
    state: &AppState,
    scoped_key: &str,
    payload_hash: &str,
    action_label: &str,
    default_replay_status: StatusCode,
) -> AppResult<Option<IdempotencyClaim>> {
    let existing = sqlx::query_as!(
        IdempotencyRow,
        r#"
            SELECT
                payload_hash,
                status AS "status: IdempotencyStatus",
                response_code,
                response_body
            FROM idempotency_keys
            WHERE key = $1 AND expires_at > NOW()
        "#,
        scoped_key,
    )
    .fetch_optional(&state.db)
    .await?;

    let Some(existing) = existing else {
        return Ok(None);
    };

    if existing.payload_hash != payload_hash {
        return Err(AppError::UnprocessableEntity(
            "Idempotency-Key was already used with a different request payload".into(),
        ));
    }

    match existing.status {
        IdempotencyStatus::Processing => Err(AppError::Conflict(format!(
            "This {action_label} is still being processed, please wait"
        ))),
        IdempotencyStatus::Completed => {
            let code = existing
                .response_code
                .and_then(|c| StatusCode::from_u16(c as u16).ok())
                .unwrap_or(default_replay_status);
            let body = existing.response_body.unwrap_or(Value::Null);
            Ok(Some(IdempotencyClaim::Replay(
                (code, Json(body)).into_response(),
            )))
        }
        IdempotencyStatus::Failed => Err(AppError::Conflict(format!(
            "The previous {action_label} attempt failed, please retry with a new Idempotency-Key"
        ))),
    }
}

pub async fn attach_order_id(
    tx: &mut Transaction<'_, Postgres>,
    scoped_key: &str,
    order_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        "UPDATE idempotency_keys SET order_id = $1 WHERE key = $2",
        order_id,
        scoped_key,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn complete_idempotency_key(
    tx: &mut Transaction<'_, Postgres>,
    scoped_key: &str,
    status_code: StatusCode,
    response_body: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
            UPDATE idempotency_keys
            SET status = $1, response_code = $2, response_body = $3
            WHERE key = $4
        "#,
        IdempotencyStatus::Completed as IdempotencyStatus,
        status_code.as_u16() as i32,
        response_body,
        scoped_key,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Marks every still-`PROCESSING` key linked to `order_id` as `COMPLETED` with a replayable body.
///
/// Used when an order is finalized as paid outside the original checkout request
/// (webhook or reconciler). Returns the resolved keys so callers can clear their Redis locks
/// after commit.
pub async fn complete_order_idempotency_keys(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
    response_body: &Value,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar!(
        r#"
            UPDATE idempotency_keys
            SET status = $1, response_code = $2, response_body = $3
            WHERE order_id = $4 AND status = $5
            RETURNING key
        "#,
        IdempotencyStatus::Completed as IdempotencyStatus,
        StatusCode::OK.as_u16() as i32,
        response_body,
        order_id,
        IdempotencyStatus::Processing as IdempotencyStatus,
    )
    .fetch_all(&mut **tx)
    .await
}

/// Marks every still-`PROCESSING` key linked to `order_id` as `FAILED`.
///
/// Returns the resolved keys so callers can clear their Redis locks after commit.
pub async fn fail_order_idempotency_keys(
    tx: &mut Transaction<'_, Postgres>,
    order_id: Uuid,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar!(
        r#"
            UPDATE idempotency_keys
            SET status = $1
            WHERE order_id = $2 AND status = $3
            RETURNING key
        "#,
        IdempotencyStatus::Failed as IdempotencyStatus,
        order_id,
        IdempotencyStatus::Processing as IdempotencyStatus,
    )
    .fetch_all(&mut **tx)
    .await
}

pub async fn mark_idempotency_failed(state: &AppState, scoped_key: &str) {
    if let Err(err) = sqlx::query!(
        "UPDATE idempotency_keys SET status = $1 WHERE key = $2",
        IdempotencyStatus::Failed as IdempotencyStatus,
        scoped_key,
    )
    .execute(&state.db)
    .await
    {
        tracing::warn!(
            error = %err,
            key = %scoped_key,
            "Failed to mark idempotency key as FAILED"
        );
    }

    clear_redis_idempotency_lock(&state.redis, scoped_key).await;
}

pub async fn clear_redis_idempotency_lock(redis: &ConnectionManager, scoped_key: &str) {
    let mut redis_conn = redis.clone();
    match tokio::time::timeout(
        REDIS_IDEM_TIMEOUT,
        redis::cmd("DEL")
            .arg(format!("idem:{scoped_key}"))
            .query_async::<()>(&mut redis_conn),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(
                error = %err,
                key = %scoped_key,
                "Failed to delete idempotency lock from Redis"
            );
        }
        Err(_) => {
            tracing::warn!(
                key = %scoped_key,
                "Timed out deleting idempotency lock from Redis"
            );
        }
    }
}

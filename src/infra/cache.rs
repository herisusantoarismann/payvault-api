use std::{
    future::Future,
    sync::LazyLock,
    time::Duration,
};

use moka::future::Cache;
use redis::{aio::ConnectionManager, AsyncCommands};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AppError, AppResult};

/// Redis Pub/Sub channel for broadcasting L1 cache invalidation across instances.
pub const PRODUCTS_INVALIDATION_CHANNEL: &str = "cache:invalidate:products";

/// L1 in-memory LRU cache (TTL 3 seconds) shared across all requests in this process.
///
/// Using `moka::future::Cache::try_get_with` automatically provides singleflight
/// deduplication on cache misses.
static L1_CACHE: LazyLock<Cache<String, String>> = LazyLock::new(|| {
    Cache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(3))
        .build()
});

/// Reads from L1 (`moka`, 3s) -> L2 (Redis) -> DB `loader`, with singleflight and fail-open.
///
/// If Redis is unavailable, errors are logged as warnings and requests transparently
/// fall back to `loader` (fail-open).
pub async fn get_or_load<T, F, Fut>(
    redis: &ConnectionManager,
    key: &str,
    l2_ttl_secs: u64,
    loader: F,
) -> AppResult<T>
where
    T: Serialize + DeserializeOwned,
    F: FnOnce() -> Fut,
    Fut: Future<Output = AppResult<T>>,
{
    let redis_conn = redis.clone();
    let key_owned = key.to_string();

    let json = L1_CACHE
        .try_get_with(key_owned.clone(), async move {
            let mut conn = redis_conn;

            // 1. Try L2 (Redis) — fail-open if Redis is down
            match conn.get::<_, Option<String>>(&key_owned).await {
                Ok(Some(cached)) => return Ok::<String, AppError>(cached),
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(cache_key = %key_owned, error = %err, "Redis L2 GET failed, falling back to DB");
                }
            }

            // 2. Cache miss -> run DB loader (deduplicated via moka singleflight)
            let data = loader().await?;
            let serialized =
                serde_json::to_string(&data).map_err(|e| AppError::Internal(e.to_string()))?;

            // 3. Populate L2 (Redis) — fail-open if Redis is down
            if let Err(err) = conn
                .set_ex::<_, _, ()>(&key_owned, &serialized, l2_ttl_secs)
                .await
            {
                tracing::warn!(cache_key = %key_owned, error = %err, "Redis L2 SET failed (fail-open)");
            }

            Ok(serialized)
        })
        .await
        .map_err(|err| match err.as_ref() {
            AppError::BadRequest(m) => AppError::BadRequest(m.clone()),
            AppError::Unauthorized(m) => AppError::Unauthorized(m.clone()),
            AppError::Forbidden(m) => AppError::Forbidden(m.clone()),
            AppError::NotFound(m) => AppError::NotFound(m.clone()),
            AppError::Conflict(m) => AppError::Conflict(m.clone()),
            AppError::PreconditionFailed(m) => AppError::PreconditionFailed(m.clone()),
            AppError::UnprocessableEntity(m) => AppError::UnprocessableEntity(m.clone()),
            AppError::TooManyRequests => AppError::TooManyRequests,
            AppError::ServiceUnavailable(m) => AppError::ServiceUnavailable(m.clone()),
            other => AppError::Internal(other.to_string()),
        })?;

    serde_json::from_str::<T>(&json).map_err(|e| AppError::Internal(e.to_string()))
}

/// Computes a quoted SHA-256 `ETag` header value from any serializable payload.
pub fn compute_etag<T: Serialize>(value: &T) -> AppResult<String> {
    let bytes = serde_json::to_vec(value).map_err(|e| AppError::Internal(e.to_string()))?;
    let hash = Sha256::digest(&bytes);
    let short_hex = &hex::encode(hash)[..16];
    Ok(format!("\"{short_hex}\""))
}

/// Clears local L1 cache, deletes matching L2 keys in Redis, and broadcasts Pub/Sub invalidation.
pub async fn invalidate_products(redis: &ConnectionManager) {
    L1_CACHE.invalidate_all();

    let mut conn = redis.clone();

    // Non-blocking SCAN for cached product keys (e.g. products:all, products:q:...) in Redis
    let mut cursor: u64 = 0;
    loop {
        let scan_res: Result<(u64, Vec<String>), _> = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg("products:*")
            .arg("COUNT")
            .arg(100)
            .query_async(&mut conn)
            .await;

        match scan_res {
            Ok((next_cursor, keys)) => {
                if !keys.is_empty() {
                    if let Err(err) = conn.del::<_, ()>(keys).await {
                        tracing::warn!(error = %err, "Failed to delete product keys from Redis");
                    }
                }
                cursor = next_cursor;
                if cursor == 0 {
                    break;
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "Failed to scan product keys in Redis");
                break;
            }
        }
    }

    if let Err(err) = conn
        .publish::<_, _, ()>(PRODUCTS_INVALIDATION_CHANNEL, "invalidate")
        .await
    {
        tracing::warn!(error = %err, "Failed to publish product cache invalidation");
    }
}

/// Clears all entries from the local L1 cache (called by Redis Pub/Sub listener).
pub fn clear_l1_cache() {
    L1_CACHE.invalidate_all();
}

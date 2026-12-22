use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, LazyLock,
    },
    time::Duration,
};

use futures_util::StreamExt;
use moka::future::Cache;
use redis::{aio::ConnectionManager, AsyncCommands};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AppError, AppResult};

/// Redis Pub/Sub channel for broadcasting L1 cache invalidation across instances.
pub const PRODUCTS_INVALIDATION_CHANNEL: &str = "cache:invalidate:products";

/// Short timeout so unreachable Redis fails open quickly instead of blocking requests.
const REDIS_TIMEOUT: Duration = Duration::from_millis(250);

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

            // 1. Try L2 (Redis) — fail-open if Redis is down or slow
            match tokio::time::timeout(REDIS_TIMEOUT, conn.get::<_, Option<String>>(&key_owned))
                .await
            {
                Ok(Ok(Some(cached))) => return Ok::<String, AppError>(cached),
                Ok(Ok(None)) => {}
                Ok(Err(err)) => {
                    tracing::warn!(cache_key = %key_owned, error = %err, "Redis L2 GET failed, falling back to DB");
                }
                Err(_) => {
                    tracing::warn!(cache_key = %key_owned, "Redis L2 GET timed out, falling back to DB");
                }
            }

            // 2. Cache miss -> run DB loader (deduplicated via moka singleflight)
            let data = loader().await?;
            let serialized =
                serde_json::to_string(&data).map_err(|e| AppError::Internal(e.to_string()))?;

            // 3. Populate L2 (Redis) — fail-open if Redis is down or slow
            match tokio::time::timeout(
                REDIS_TIMEOUT,
                conn.set_ex::<_, _, ()>(&key_owned, &serialized, l2_ttl_secs),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    tracing::warn!(cache_key = %key_owned, error = %err, "Redis L2 SET failed (fail-open)");
                }
                Err(_) => {
                    tracing::warn!(cache_key = %key_owned, "Redis L2 SET timed out (fail-open)");
                }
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
    let mut redis_available = true;
    loop {
        let scan_res = tokio::time::timeout(
            REDIS_TIMEOUT,
            redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg("products:*")
                .arg("COUNT")
                .arg(100)
                .query_async::<(u64, Vec<String>)>(&mut conn),
        )
        .await;

        match scan_res {
            Ok(Ok((next_cursor, keys))) => {
                if !keys.is_empty() {
                    match tokio::time::timeout(REDIS_TIMEOUT, conn.del::<_, ()>(keys)).await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            tracing::warn!(error = %err, "Failed to delete product keys from Redis");
                        }
                        Err(_) => {
                            tracing::warn!("Timed out deleting product keys from Redis");
                            redis_available = false;
                            break;
                        }
                    }
                }
                cursor = next_cursor;
                if cursor == 0 {
                    break;
                }
            }
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "Failed to scan product keys in Redis");
                redis_available = false;
                break;
            }
            Err(_) => {
                tracing::warn!("Timed out scanning product keys in Redis");
                redis_available = false;
                break;
            }
        }
    }

    if !redis_available {
        return;
    }

    match tokio::time::timeout(
        REDIS_TIMEOUT,
        conn.publish::<_, _, ()>(PRODUCTS_INVALIDATION_CHANNEL, "invalidate"),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(error = %err, "Failed to publish product cache invalidation");
        }
        Err(_) => {
            tracing::warn!("Timed out publishing product cache invalidation");
        }
    }
}

/// Clears all entries from the local L1 cache (called by Redis Pub/Sub listener).
pub fn clear_l1_cache() {
    L1_CACHE.invalidate_all();
}

/// Spawns a background task subscribed to [`PRODUCTS_INVALIDATION_CHANNEL`] so all
/// API instances clear their local L1 cache when any instance invalidates products.
pub fn spawn_l1_invalidation_listener(redis_url: String, shutdown: Arc<AtomicBool>) {
    tokio::spawn(async move {
        let mut backoff_secs = 1u64;
        while !shutdown.load(Ordering::Relaxed) {
            let client = match redis::Client::open(redis_url.as_str()) {
                Ok(c) => c,
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to create Redis client for L1 invalidation");
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(30);
                    continue;
                }
            };

            let mut pubsub = match client.get_async_pubsub().await {
                Ok(ps) => ps,
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to connect Redis Pub/Sub for L1 invalidation");
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(30);
                    continue;
                }
            };

            if let Err(err) = pubsub.subscribe(PRODUCTS_INVALIDATION_CHANNEL).await {
                tracing::warn!(error = %err, "Failed to subscribe to L1 invalidation channel");
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(30);
                continue;
            }

            backoff_secs = 1;
            tracing::info!(channel = PRODUCTS_INVALIDATION_CHANNEL, "L1 cache invalidation listener subscribed");

            let mut stream = pubsub.on_message();
            loop {
                tokio::select! {
                    maybe_msg = stream.next() => {
                        match maybe_msg {
                            Some(_) => {
                                clear_l1_cache();
                                tracing::debug!("Cleared local L1 cache from Pub/Sub invalidation event");
                            }
                            None => {
                                tracing::warn!("L1 cache invalidation Pub/Sub stream ended, reconnecting");
                                break;
                            }
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        if shutdown.load(Ordering::Relaxed) {
                            tracing::info!("Stopping L1 cache invalidation listener");
                            return;
                        }
                    }
                }
            }
        }
    });
}

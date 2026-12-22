use std::sync::LazyLock;

use chrono::Utc;
use redis::aio::ConnectionManager;
use uuid::Uuid;

use crate::error::{AppError, AppResult};

const SLIDING_WINDOW_LUA: &str = r#"
    local key = KEYS[1]
    local now = tonumber(ARGV[1])
    local window = tonumber(ARGV[2])
    local limit = tonumber(ARGV[3])
    local member = ARGV[4]

    redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
    local count = redis.call('ZCARD', key)
    if count >= limit then
        return 0
    end
    redis.call('ZADD', key, now, member)
    redis.call('PEXPIRE', key, window)
    return 1
    "#;

static SLIDING_WINDOW_SCRIPT: LazyLock<redis::Script> =
    LazyLock::new(|| redis::Script::new(SLIDING_WINDOW_LUA));

pub async fn check_rate_limit(
    redis: &ConnectionManager,
    key: &str,
    limit: i64,
    window_ms: i64,
) -> AppResult<()> {
    let now_ms = Utc::now().timestamp_millis();
    let mut conn = redis.clone();

    let allowed: i32 = SLIDING_WINDOW_SCRIPT
        .key(key)
        .arg(now_ms)
        .arg(window_ms)
        .arg(limit)
        .arg(Uuid::new_v4().to_string())
        .invoke_async(&mut conn)
        .await?;

    if allowed == 0 {
        return Err(AppError::TooManyRequests);
    }

    Ok(())
}

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::error::{AppError, AppResult};

/// Lifecycle state of a [`CircuitBreaker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug)]
struct CircuitInner {
    state: CircuitState,
    failure_count: u32,
    opened_at: Option<Instant>,
    half_open_in_flight: bool,
}

/// Thread-safe circuit breaker protecting calls to external dependencies.
///
/// Transitions:
/// - `Closed` -> `Open` after `failure_threshold` consecutive upstream failures.
/// - `Open` -> `HalfOpen` after `open_timeout` elapses (allows 1 probe request at a time).
/// - `HalfOpen` -> `Closed` on probe success, or back to `Open` on probe failure.
#[derive(Clone, Debug)]
pub struct CircuitBreaker {
    name: &'static str,
    failure_threshold: u32,
    open_timeout: Duration,
    inner: Arc<Mutex<CircuitInner>>,
}

struct Permit<'a> {
    cb: &'a CircuitBreaker,
    is_probe: bool,
    resolved: bool,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        // Release the Half-Open probe slot if the caller was cancelled/dropped mid-flight.
        if !self.resolved && self.is_probe {
            let mut inner = self.cb.lock_inner();
            inner.half_open_in_flight = false;
        }
    }
}

impl<'a> Permit<'a> {
    fn finish<T>(mut self, result: &AppResult<T>) {
        self.resolved = true;
        match result {
            Ok(_) => self.cb.record_success(self.is_probe),
            Err(err) if is_upstream_failure(err) => self.cb.record_failure(self.is_probe),
            Err(_) => {
                if self.is_probe {
                    let mut inner = self.cb.lock_inner();
                    inner.half_open_in_flight = false;
                }
            }
        }
    }
}

impl CircuitBreaker {
    /// Creates a new [`CircuitBreaker`] with the given threshold and cooldown window.
    pub fn new(name: &'static str, failure_threshold: u32, open_timeout: Duration) -> Self {
        Self {
            name,
            failure_threshold: failure_threshold.max(1),
            open_timeout,
            inner: Arc::new(Mutex::new(CircuitInner {
                state: CircuitState::Closed,
                failure_count: 0,
                opened_at: None,
                half_open_in_flight: false,
            })),
        }
    }

    /// Returns the current circuit state (promoting expired `Open` state to `HalfOpen`).
    pub fn state(&self) -> CircuitState {
        let mut inner = self.lock_inner();
        self.refresh_open_state(&mut inner);
        inner.state
    }

    /// Executes an async upstream operation if the circuit permits it.
    pub async fn call<F, Fut, T>(&self, op: F) -> AppResult<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = AppResult<T>>,
    {
        let permit = self.acquire()?;
        let res = op().await;
        permit.finish(&res);
        res
    }

    pub async fn call_classified<F, Fut, T, P>(&self, op: F, is_failure: P) -> AppResult<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
        P: FnOnce(&T) -> bool,
    {
        let permit = self.acquire()?;
        let outcome = op().await;
        let synthetic = if is_failure(&outcome) {
            Err(AppError::ServiceUnavailable(String::new()))
        } else {
            Ok(())
        };
        permit.finish(&synthetic);
        Ok(outcome)
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, CircuitInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn refresh_open_state(&self, inner: &mut CircuitInner) {
        if inner.state == CircuitState::Open {
            if let Some(opened_at) = inner.opened_at {
                if opened_at.elapsed() >= self.open_timeout {
                    inner.state = CircuitState::HalfOpen;
                    inner.half_open_in_flight = false;
                    tracing::info!(
                        breaker = self.name,
                        "Circuit breaker transitioning Open -> HalfOpen"
                    );
                }
            }
        }
    }

    fn acquire(&self) -> AppResult<Permit<'_>> {
        let mut inner = self.lock_inner();
        self.refresh_open_state(&mut inner);

        match inner.state {
            CircuitState::Closed => Ok(Permit {
                cb: self,
                is_probe: false,
                resolved: false,
            }),
            CircuitState::Open => Err(AppError::ServiceUnavailable(format!(
                "The {} service is temporarily unavailable, please try again shortly",
                self.name
            ))),
            CircuitState::HalfOpen => {
                if inner.half_open_in_flight {
                    return Err(AppError::ServiceUnavailable(format!(
                        "The {} service is currently recovering, please try again shortly",
                        self.name
                    )));
                }
                inner.half_open_in_flight = true;
                Ok(Permit {
                    cb: self,
                    is_probe: true,
                    resolved: false,
                })
            }
        }
    }

    fn record_success(&self, is_probe: bool) {
        let mut inner = self.lock_inner();
        let was_degraded = inner.state != CircuitState::Closed || is_probe;
        inner.state = CircuitState::Closed;
        inner.failure_count = 0;
        inner.opened_at = None;
        inner.half_open_in_flight = false;
        if was_degraded {
            tracing::info!(breaker = self.name, "Circuit breaker recovered -> Closed");
        }
    }

    fn record_failure(&self, is_probe: bool) {
        let mut inner = self.lock_inner();
        inner.half_open_in_flight = false;

        if is_probe || inner.state == CircuitState::HalfOpen {
            inner.state = CircuitState::Open;
            inner.opened_at = Some(Instant::now());
            tracing::warn!(
                breaker = self.name,
                "Half-Open probe failed, circuit breaker returning to Open"
            );
            return;
        }

        inner.failure_count += 1;
        if inner.failure_count >= self.failure_threshold {
            inner.state = CircuitState::Open;
            inner.opened_at = Some(Instant::now());
            tracing::warn!(
                breaker = self.name,
                failures = inner.failure_count,
                cooldown_secs = self.open_timeout.as_secs(),
                "Failure threshold reached, circuit breaker Open"
            );
        }
    }
}

fn is_upstream_failure(err: &AppError) -> bool {
    matches!(err, AppError::ServiceUnavailable(_) | AppError::Internal(_))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test]
    async fn closed_to_open_after_threshold_failures() {
        let cb = CircuitBreaker::new("gateway", 3, Duration::from_secs(30));
        let calls = Arc::new(AtomicU32::new(0));

        for _ in 0..3 {
            let calls_ref = calls.clone();
            let err = cb
                .call(|| async move {
                    calls_ref.fetch_add(1, Ordering::SeqCst);
                    Err::<(), _>(AppError::ServiceUnavailable("down".into()))
                })
                .await
                .unwrap_err();
            assert!(matches!(err, AppError::ServiceUnavailable(_)));
        }

        assert_eq!(cb.state(), CircuitState::Open);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // 4th call must fail fast without invoking closure.
        let calls_ref = calls.clone();
        let err = cb
            .call(|| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                Ok::<_, AppError>(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::ServiceUnavailable(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn open_transitions_to_half_open_and_recovers_on_success() {
        let cb = CircuitBreaker::new("gateway", 2, Duration::from_millis(25));

        for _ in 0..2 {
            let _ = cb
                .call(|| async { Err::<(), _>(AppError::Internal("timeout".into())) })
                .await;
        }
        assert_eq!(cb.state(), CircuitState::Open);

        tokio::time::sleep(Duration::from_millis(35)).await;
        assert_eq!(cb.state(), CircuitState::HalfOpen);

        let res = cb.call(|| async { Ok::<_, AppError>(42) }).await.unwrap();
        assert_eq!(res, 42);
        assert_eq!(cb.state(), CircuitState::Closed);
    }

    #[tokio::test]
    async fn half_open_probe_failure_reopens_circuit() {
        let cb = CircuitBreaker::new("gateway", 1, Duration::from_millis(20));
        let _ = cb
            .call(|| async { Err::<(), _>(AppError::ServiceUnavailable("down".into())) })
            .await;
        assert_eq!(cb.state(), CircuitState::Open);

        tokio::time::sleep(Duration::from_millis(30)).await;
        let _ = cb
            .call(|| async { Err::<(), _>(AppError::ServiceUnavailable("still down".into())) })
            .await;
        assert_eq!(cb.state(), CircuitState::Open);
    }

    #[tokio::test]
    async fn half_open_allows_only_one_in_flight_probe() {
        let cb = CircuitBreaker::new("gateway", 1, Duration::from_millis(20));
        let _ = cb
            .call(|| async { Err::<(), _>(AppError::ServiceUnavailable("down".into())) })
            .await;

        tokio::time::sleep(Duration::from_millis(30)).await;

        let cb1 = cb.clone();
        let probe = tokio::spawn(async move {
            cb1.call(|| async {
                tokio::time::sleep(Duration::from_millis(40)).await;
                Ok::<_, AppError>("ok")
            })
            .await
        });

        tokio::time::sleep(Duration::from_millis(10)).await;
        let second = cb.call(|| async { Ok::<_, AppError>("blocked") }).await;
        assert!(matches!(second, Err(AppError::ServiceUnavailable(_))));

        assert_eq!(probe.await.unwrap().unwrap(), "ok");
        assert_eq!(cb.state(), CircuitState::Closed);
    }

    #[tokio::test]
    async fn bad_request_does_not_trip_breaker() {
        let cb = CircuitBreaker::new("gateway", 2, Duration::from_secs(30));
        for _ in 0..5 {
            let _ = cb
                .call(|| async { Err::<(), _>(AppError::BadRequest("invalid".into())) })
                .await;
        }
        assert_eq!(cb.state(), CircuitState::Closed);
    }

    #[tokio::test]
    async fn cancelled_half_open_probe_releases_slot() {
        let cb = CircuitBreaker::new("gateway", 1, Duration::from_millis(20));
        let _ = cb
            .call(|| async { Err::<(), _>(AppError::ServiceUnavailable("down".into())) })
            .await;
        tokio::time::sleep(Duration::from_millis(30)).await;

        {
            let fut = cb.call(|| async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok::<_, AppError>("never")
            });
            tokio::pin!(fut);
            // Poll once so permit is acquired inside HalfOpen, then drop before completion.
            let _ = tokio::time::timeout(Duration::from_millis(5), &mut fut).await;
        }

        let res = cb.call(|| async { Ok::<_, AppError>("recovered") }).await;
        assert_eq!(res.unwrap(), "recovered");
        assert_eq!(cb.state(), CircuitState::Closed);
    }
}

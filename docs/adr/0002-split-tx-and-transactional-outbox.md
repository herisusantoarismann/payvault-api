# ADR 0002: Split Database Transactions and Transactional Outbox Pattern

- **Status:** Accepted
- **Date:** 2026-12-21

## Context

Checkout (`POST /api/checkout`) must reserve inventory in PostgreSQL and then call an external payment gateway over HTTP to create a payment URL. Similarly, payment confirmation (`POST /api/webhooks/payment`) must mark orders `PAID` and trigger downstream side effects (receipt dispatch and live browser updates).

Holding a PostgreSQL transaction open across an external HTTP call exhausts the connection pool if the gateway is slow or unavailable, locks product rows for seconds, and increases lock contention across concurrent buyers. Sending emails directly inside a webhook handler risks webhook timeouts and inconsistency between database state and sent notifications.

## Decision

1. **Split checkout into short transactions around the external HTTP call:**
   - **Tx #1:** Acquire consistent row locks (`product_id ASC`), atomically decrement stock (`WHERE stock >= qty`), validate `expected_total`, insert order as `CREATING_PAYMENT` and `order_items`, then `COMMIT`.
   - **External call (outside DB tx):** Call the payment gateway via `reqwest` with a 5-second timeout wrapped in a thread-safe `CircuitBreaker` (`Closed` -> `Open` -> `HalfOpen` with RAII probe-slot guard).
   - **Tx #2 (success):** Transition order to `WAITING_PAYMENT`, save `payment_url`, and mark `idempotency_keys` as `COMPLETED`.
   - **Compensating Tx (failure):** Transition order to `FAILED`, restore product stock in consistent order, invalidate product caches, and mark `idempotency_keys` as `FAILED`.
2. **Use the Transactional Outbox pattern (`outbox_events`) with a dedicated `worker` binary (`src/bin/worker.rs`):**
   - `POST /api/webhooks/payment` verifies raw-body HMAC-SHA256 (`subtle::ConstantTimeEq`), updates the order to `PAID`, and inserts a `SEND_RECEIPT` event (`queue_tier = 'critical'`, `status = 'PENDING'`) in the **same** database transaction.
   - `worker.rs` runs as a separate process (bulkhead isolation), polling with `FOR UPDATE SKIP LOCKED`, prioritizing `critical` over `bulk`, applying exponential backoff with jitter, and moving events to `DEAD` (DLQ) after 5 failed attempts.
3. **Run periodic reconciliation for stale orders:**
   - Orders stuck in `WAITING_PAYMENT` or `CREATING_PAYMENT` longer than 10 minutes (e.g., client disconnected or server crashed mid-flight) are reconciled to `EXPIRED`/`FAILED`, stock is restored, and Redis Pub/Sub notifies any active SSE listeners.

## Consequences

- **Positive:** Database locks are held only for milliseconds, gateway outages fail fast via the circuit breaker without draining the DB pool, webhook responses stay fast and durable, and side effects survive crashes with bounded retries and DLQ visibility.
- **Negative / Trade-offs:** Eventual consistency between `Tx #1` and `Tx #2` (mitigated by `CREATING_PAYMENT` status and reconciliation cron) and extra operational complexity of running a separate `worker` binary.

## Alternatives Considered

- **Single DB transaction wrapping HTTP gateway call:** Simple, but catastrophically degrades pool availability under slow/failing upstreams.
- **In-process background task (`tokio::spawn`) for receipts:** Loses events on process crash and couples worker load to the HTTP server.

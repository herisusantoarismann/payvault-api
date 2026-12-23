# ADR 0003: Scaling Limits, Known Trade-offs, and 10x Roadmap

- **Status:** Accepted (updated 2026-12-23)
- **Date:** 2026-12-22

## Context

PayVault is designed as a stateless modular monolith (`api`) plus a dedicated background process (`worker`) backed by PostgreSQL 16 and Redis 7. That architecture keeps operational complexity low and handles small-to-medium production traffic cleanly, while maintaining strong correctness guarantees (idempotency, double-entry ledger invariants, deadlock-free lock ordering, and safe gateway reconciliation).

This ADR tracks which bottlenecks have already been mitigated, the trade-offs introduced by those mitigations, and what remains for **10x+ traffic**.

## Implemented Mitigations & Trade-offs

### 1. Parallel Order Reconciliation & Independent Worker Jobs (`src/services/worker.rs`, `src/bin/worker.rs`)
- **Implemented:** Sweeps all stale `WAITING_PAYMENT` / `CREATING_PAYMENT` orders in batches of 32 (`buffer_unordered(8)`), tracks `seen_ids` per sweep so still-pending orders do not spin infinitely, and expands the partial index `orders_status_created_idx` to include `CREATING_PAYMENT`.
- **Implemented:** The outbox poller and the cron jobs (reconcile, cleanup, audit) run as separate Tokio tasks, so a long reconciliation sweep never stalls receipt delivery. Both stop via a `watch` channel on shutdown with a 10s grace period.
- **Remaining 10x limit:** `seen_ids` grows with the sweep size (`NOT (id = ANY($3))`); a `(created_at, id)` keyset cursor would keep each batch query constant-cost. Horizontal scaling across worker replicas is already safe via `FOR UPDATE SKIP LOCKED`.

### 2. Incremental Ledger Audit (`audit_ledger` in `src/services/worker.rs`)
- **Implemented:** Uses a single-row checkpoint (`ledger_audit_state`) to sum only new rows (`id > last_entry_id`) and validate balance only for `transaction_id`s touched in that window.
- **Trade-off:** Applies a 5-second age filter (`created_at < NOW() - INTERVAL '5 seconds'`) before advancing the `BIGSERIAL` watermark.
- **Known gap:** `BIGSERIAL` ids are assigned at insert time, not commit time. A transaction that inserts id 100 but commits after id 101 is already audited (and after the 5s window) is skipped permanently. The age filter makes this unlikely, not impossible. A strict fix bounds the watermark by `pg_snapshot_xmin(pg_current_snapshot())` (only advance past transactions that are guaranteed finished). At tens of millions of rows, monthly partitioning on `created_at` and read-replica execution are the next step.

### 3. Batched Stock & Order Item SQL with Explicit Lock Ordering
- **Implemented:** `create_order_tx1` decrements stock and inserts `order_items` via single `UNNEST` queries; `restore_order_stock` restores all items in one `UPDATE ... FROM` statement.
- **Lock ordering:** `UPDATE ... FROM` locks rows in join-plan order, not by id. Both paths therefore first run `SELECT ... ORDER BY id FOR UPDATE` on the affected products, so checkout, cancel, webhook and reconciliation always acquire product locks in ascending id order.
- **Limit:** Checkout accepts at most 100 items per order to bound lock count and payload size.

### 4. In-Memory Product Cache Version (`src/infra/cache.rs`)
- **Implemented:** Reads the product cache version from a process-local `AtomicU64` (zero extra Redis `GET` roundtrips per product request). Startup and Pub/Sub reconnects call `sync_products_cache_version`, and invalidations publish the incremented version over `cache:invalidate:products`.
- **Trade-off:** If a replica misses a Pub/Sub message during a brief network blip before reconnecting, it can serve stale versioned keys until reconnect sync or L1/L2 TTL expiration (3s / 30s).

### 5. Per-Order SSE Channel Map (`src/infra/order_events.rs`, `src/routes/orders/stream.rs`)
- **Implemented:** Replaced the global broadcast channel with `HashMap<Uuid, broadcast::Sender<String>>` managed by an RAII `OrderSubscription` guard that drops empty entries automatically.
- **Implemented:** Streams end on graceful shutdown (otherwise Axum would wait on them indefinitely), after a 15-minute lifetime (auth is only checked on connect; `EventSource` reconnects and re-authenticates), and re-read the order from PostgreSQL when the broadcast receiver lags.

### 6. Dual Rate Limiting & JWT Role Trade-off
- **Implemented:** Login enforces both per-IP (`20/min`) and per-email (`5/min`) sliding-window limits; register enforces per-IP (`10/min`).
- **Client IP:** `X-Forwarded-For` is only honoured when the TCP peer is listed in `TRUSTED_PROXIES`; the header is then read right-to-left, skipping trusted hops. Without a trusted proxy the peer address is used, so clients cannot rotate the header to bypass the per-IP limit.
- **Implemented:** `UserRole` is embedded in access-token JWT claims so `AdminUser` performs zero DB queries per request.
- **Trade-off:** Revoking or downgrading an admin's role takes effect immediately on token refresh (which re-reads `users.role`), or at most **15 minutes** later when the current access token expires.

### 7. Outbox Leasing, Draining & Retention
- **Implemented:** `process_outbox_batch` leases events via an atomic CTE (`UPDATE ... RETURNING`) with `attempts` as an optimistic fencing token, dispatches outside any DB transaction, and deletes `SENT` events older than 7 days (`cleanup_sent_outbox_events`).
- **Implemented:** Each 2s tick calls `drain_outbox`, which processes batches of 50 back to back until the queue is empty (at most 20 batches per tick), instead of one fixed batch per tick.

### 8. Wallet Top-ups (`src/routes/topups.rs`)
- **Implemented:** `POST /api/wallet/topups` creates a `PENDING` top-up and a gateway payment link (idempotent, same circuit breaker as checkout). The shared payment webhook routes by reference id: a `PAID` event locks the top-up row, then posts `TOPUP_OUT` on `SYSTEM_CLEARING` and `TOPUP_IN` on the wallet in the same transaction. A table constraint ties `SUCCEEDED` to a non-null `ledger_transaction_id`.
- **Trade-off:** Every top-up updates the single `SYSTEM_CLEARING` row, which serializes concurrent top-ups on one row lock. At high volume, shard the clearing account (N rows, pick by hash) or stop maintaining `cached_balance` for system accounts and derive it from the ledger.
- **Trade-off:** A `PAID` event after `EXPIRED`/`FAILED` is rejected with 409, mirroring orders. A real integration would need a manual-review or auto-refund path for money captured after expiry.

### 9. Per-User Lock for Account Deletion (`lock_active_users_shared` in `src/routes/users.rs`)
- **Problem:** Deleting an account only checked for a zero balance. A top-up paid after deletion would credit a wallet nobody can reach, and a top-up, checkout or transfer could start between the check and the soft delete.
- **Implemented:** The `users` row acts as a per-user lock. Deletion takes it `FOR UPDATE`, then rejects with 409 while the wallet has a balance, a top-up is `PENDING`, or an order is `CREATING_PAYMENT`/`WAITING_PAYMENT`. Top-up creation, checkout and transfers take it `FOR SHARE` (users before accounts/products, ids ascending), so they either finish before the deletion checks or see `deleted_at` and stop.
- **Trade-off:** One extra row lock per money-moving request. Shared locks do not block each other, so normal traffic is unaffected; only a user's own deletion waits for their in-flight requests.

## Remaining Backlog

### Order Payments Not Yet in the Ledger
- Wallet top-ups are in the ledger (see section 8), but `PAID` orders still do not post ledger entries, and `EntryType::Payment` / `Refund` and `MERCHANT_ESCROW` remain unused.
- **Planned fix:** Post balanced order settlements (`SYSTEM_CLEARING -> MERCHANT_ESCROW` for gateway payments) in the webhook transaction, and allow paying an order from the wallet (`USER_WALLET -> MERCHANT_ESCROW`).

### Top-up Reconciliation
- A top-up whose gateway call ends ambiguously stays `PENDING` until the gateway sends `FAILED`/`EXPIRED`. The worker does not yet probe the gateway for stale top-ups the way it does for orders.

### Webhook Replay Window
- Webhooks are HMAC-verified and idempotent, but the signature does not cover a timestamp, so a captured request stays valid forever. Real gateways sign `timestamp.body` and reject requests older than ~5 minutes.

### Observability & Layering
- Structured JSON logging is in place, but Prometheus `/metrics` (HTTP latency histograms, circuit breaker state gauge, outbox `PENDING`/`DEAD` gauges) is not yet exposed.
- Handlers outside `worker` (`checkout`, `wallet`, `webhooks`) can be extracted into `src/services/` as domain complexity grows.

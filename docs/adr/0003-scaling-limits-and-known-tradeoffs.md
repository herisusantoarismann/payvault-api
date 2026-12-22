# ADR 0003: Scaling Limits, Known Trade-offs, and 10x Roadmap

- **Status:** Accepted (updated 2026-12-22)
- **Date:** 2026-12-22

## Context

PayVault is designed as a stateless modular monolith (`api`) plus a dedicated background process (`worker`) backed by PostgreSQL 16 and Redis 7. That architecture keeps operational complexity low and handles small-to-medium production traffic cleanly, while maintaining strong correctness guarantees (idempotency, double-entry ledger invariants, deadlock-free lock ordering, and safe gateway reconciliation).

This ADR tracks which bottlenecks have already been mitigated, the trade-offs introduced by those mitigations, and what remains for **10x+ traffic**.

## Implemented Mitigations & Trade-offs

### 1. Parallel Order Reconciliation (`src/services/worker.rs`)
- **Implemented:** Sweeps all stale `WAITING_PAYMENT` / `CREATING_PAYMENT` orders in batches of 32 (`buffer_unordered(8)`), tracks `seen_ids` per sweep so still-pending orders do not spin infinitely, and expands the partial index `orders_status_created_idx` to include `CREATING_PAYMENT`.
- **Remaining 10x limit:** Single-instance loop shares one HTTP pool; horizontal scaling across multiple worker replicas is already safe via `FOR UPDATE SKIP LOCKED`.

### 2. Incremental Ledger Audit (`audit_ledger` in `src/services/worker.rs`)
- **Implemented:** Uses a single-row checkpoint (`ledger_audit_state`) to sum only new rows (`id > last_entry_id`) and validate balance only for `transaction_id`s touched in that window.
- **Trade-off:** Applies a 5-second age filter (`created_at < NOW() - INTERVAL '5 seconds'`) before advancing the `BIGSERIAL` watermark so in-flight transactions do not create false-positive sequence gaps. At tens of millions of rows, monthly partitioning on `created_at` and read-replica execution are the next step.

### 3. Batched Stock & Order Item SQL
- **Implemented:** `create_order_tx1` decrements stock and inserts `order_items` via single `UNNEST` queries; `restore_order_stock` restores all items in one `UPDATE ... FROM` statement.

### 4. In-Memory Product Cache Version (`src/infra/cache.rs`)
- **Implemented:** Reads the product cache version from a process-local `AtomicU64` (zero extra Redis `GET` roundtrips per product request). Startup and Pub/Sub reconnects call `sync_products_cache_version`, and invalidations publish the incremented version over `cache:invalidate:products`.
- **Trade-off:** If a replica misses a Pub/Sub message during a brief network blip before reconnecting, it can serve stale versioned keys until reconnect sync or L1/L2 TTL expiration (3s / 30s).

### 5. Per-Order SSE Channel Map (`src/infra/order_events.rs`)
- **Implemented:** Replaced the global broadcast channel with `HashMap<Uuid, broadcast::Sender<String>>` managed by an RAII `OrderSubscription` guard that drops empty entries automatically.

### 6. Dual Rate Limiting & JWT Role Trade-off
- **Implemented:** Login enforces both per-IP (`20/min`) and per-email (`5/min`) sliding-window limits; register enforces per-IP (`10/min`).
- **Implemented:** `UserRole` is embedded in access-token JWT claims so `AdminUser` performs zero DB queries per request.
- **Trade-off:** Revoking or downgrading an admin's role takes effect immediately on token refresh (which re-reads `users.role`), or at most **15 minutes** later when the current access token expires.

### 7. Outbox Leasing & Retention
- **Implemented:** `process_outbox_batch` leases events via an atomic CTE (`UPDATE ... RETURNING`) with `attempts` as an optimistic fencing token, dispatches outside any DB transaction, and deletes `SENT` events older than 7 days (`cleanup_sent_outbox_events`).

## Remaining Backlog

### Wallet Ledger Not Yet Coupled to Order Payments
- `POST /api/webhooks/payment` transitions orders to `PAID` and emits `SEND_RECEIPT`, while `ledger_entries` currently records inter-user wallet transfers and system-clearing top-ups.
- **Planned fix:** Post balanced double-entry order settlements (`SYSTEM_CLEARING` / `USER_WALLET` -> `MERCHANT_ESCROW`) in the webhook transaction and expose an authenticated top-up flow.

### Observability & Layering
- Structured JSON logging is in place, but Prometheus `/metrics` (HTTP latency histograms, circuit breaker state gauge, outbox `PENDING`/`DEAD` gauges) is not yet exposed.
- Handlers outside `worker` (`checkout`, `wallet`, `webhooks`) can be extracted into `src/services/` as domain complexity grows.

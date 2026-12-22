# ADR 0003: Scaling Limits, Known Trade-offs, and 10x Roadmap

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

PayVault is intentionally designed as a stateless modular monolith (`api`) plus a dedicated background process (`worker`) backed by PostgreSQL 16 and Redis 7. That architecture keeps operational complexity low and handles small-to-medium production traffic cleanly, while maintaining strong correctness guarantees (idempotency, double-entry ledger invariants, deadlock-free lock ordering, and safe gateway reconciliation).

This ADR documents what will break first at **10x traffic** and the concrete fixes planned when scale demands them.

## Known Bottlenecks & Planned Mitigations

### 1. Serial Order Reconciliation (`src/bin/worker.rs`)
- **Current limit:** Fetches at most 20 stale orders every 60 seconds and calls the payment gateway status endpoint sequentially. During a prolonged gateway outage, stale orders will accumulate faster than 20/min.
- **10x fix:** Increase batch size, execute gateway status probes concurrently with bounded concurrency (`buffer_unordered(10)` + shared `CircuitBreaker`), and run multiple worker replicas (already safe via `FOR UPDATE SKIP LOCKED`).

### 2. Full-Table Ledger Audit (`audit_ledger` in `src/bin/worker.rs`)
- **Current limit:** Runs `SUM(amount)` and `GROUP BY transaction_id` over the entire `ledger_entries` table every 60 seconds. Fine at thousands of rows; becomes expensive I/O at tens of millions of rows.
- **10x fix:** Partition `ledger_entries` by `created_at` (monthly), audit incrementally by `(created_at, id)` watermark or per-batch closing snapshots, and run audits against a read replica.

### 3. Per-Item Stock Updates in Checkout & Stock Restore
- **Current limit:** Decrements/restores stock with one `UPDATE products` roundtrip per line item inside the transaction.
- **10x fix:** Batch updates into a single statement using `UNNEST($1::int[], $2::int[])` sorted by `product_id ASC`, cutting DB roundtrips and lock hold time for large carts.

### 4. Versioned Product Cache Lookup (`src/infra/cache.rs`)
- **Current limit:** Every `GET /api/products` request performs a `GET products:version` call to Redis before checking L1/L2 cache (eliminates `SCAN`, but adds one small Redis roundtrip per read).
- **10x fix:** Cache the version counter locally in memory (`AtomicU64`) and update it solely from the existing `cache:invalidate:products` Pub/Sub listener, keeping a short TTL fallback if Pub/Sub disconnects.

### 5. Single Broadcast Channel Fanout for SSE (`src/infra/order_events.rs`)
- **Current limit:** Every active SSE connection receives all order events from the shared `tokio::sync::broadcast` channel and filters by `order_id` in memory.
- **10x fix:** Replace the single broadcast channel with a sharded map (`DashMap<Uuid, broadcast::Sender<...>>` or per-order channel registry cleaned up when receiver count hits 0).

### 6. Login Rate Limiting Dimension (`src/routes/auth/login.rs`)
- **Current limit:** Sliding-window rate limit keys only on normalized email (`rate_limit:login:{email}`). A distributed credential-stuffing attack across many emails is not throttled per source IP.
- **10x fix:** Enforce dual limits: per `(IP, email)` and a broader per-IP ceiling (respecting trusted reverse-proxy headers).

### 7. Wallet Ledger Not Yet Coupled to Order Payments
- **Current limit:** `POST /api/webhooks/payment` transitions orders to `PAID` and emits `SEND_RECEIPT`, while `ledger_entries` currently records inter-user wallet transfers and system-clearing top-ups.
- **10x fix:** Record order settlements as balanced double-entry postings (`SYSTEM_CLEARING` / `USER_WALLET` -> `MERCHANT_ESCROW`) in the webhook transaction and expose an authenticated top-up flow.

### 8. Runtime SQL vs Compile-Time Checked Queries & Observability
- **Current limit:** Uses `sqlx::query_as::<_, T>` (schema drift caught at runtime/integration tests rather than compile time), handlers mix HTTP/business/SQL layers, and there is structured JSON logging without Prometheus `/metrics`.
- **10x fix:** Introduce a service/repository split for complex domains (`checkout`, `wallet`), adopt `sqlx::query_as!` with offline `.sqlx/` cache in CI, and expose `/metrics` (HTTP latency histograms, circuit breaker state gauge, outbox `PENDING`/`DEAD` gauges).

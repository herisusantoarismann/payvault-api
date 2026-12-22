# PayVault API

A production-oriented payments, catalog, and immutable ledger backend built with **Rust (`axum 0.8` + `sqlx 0.8` + `PostgreSQL 16` + `Redis 7`)**.

Designed as a stateless modular monolith (`api`) paired with a dedicated background processor (`worker`) to demonstrate real-world backend reliability: idempotent checkout, deadlock-free locking, ambiguous gateway failure handling, HMAC-verified webhooks, transactional outbox with DLQ, double-entry ledger auditing, and live SSE updates.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Browser"] -->|HTTP + HttpOnly Cookies| API["api binary (Axum + Tower)"]
    Client -.->|SSE /api/orders/:id/stream| API
    GW["Payment Gateway / Mock"] -->|HMAC X-Signature Webhook| API

    API -->|SQL / Transactions| PG[("PostgreSQL 16")]
    API -->|L2 Cache / Rate Limit / PubSub| RD[("Redis 7")]
    API -->|5s Timeout + CircuitBreaker| GW

    Worker["worker binary (Bulkhead)"] -->|Outbox SKIP LOCKED + Audit| PG
    Worker -->|Status Probe Reconciliation| GW
    Worker -->|PubSub Order & Cache Events| RD
```

### Checkout, Webhook & Reconciliation Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Server
    participant DB as PostgreSQL
    participant G as Payment Gateway
    participant W as Worker

    C->>A: POST /api/checkout (Idempotency-Key)
    A->>DB: Tx #1: Lock products (ID ASC), reserve stock,<br/>insert order (CREATING_PAYMENT), attach key
    A->>G: POST /charge (outside DB tx, 5s timeout + CircuitBreaker)
    alt Gateway returns 200
        A->>DB: Tx #2: Update WAITING_PAYMENT (if still CREATING_PAYMENT),<br/>mark idempotency COMPLETED
        A-->>C: 201 Created + payment_url
    else Definite failure (4xx / connect refused / breaker open)
        A->>DB: Guarded compensating Tx (rows_affected == 1):<br/>mark FAILED, restore stock once, mark key FAILED
        A-->>C: 400 / 503
    else Ambiguous failure (timeout / 5xx)
        Note over A,DB: Do NOT blindly restore stock.<br/>Leave CREATING_PAYMENT + key PROCESSING.
        A-->>C: 503 Service Unavailable
        W->>G: Reconcile GET /status/{order_id}
        W->>DB: Finalize PAID (+ outbox) or FAILED/EXPIRED (+ restore stock),<br/>resolve linked idempotency_keys
    end
```

---

## Key Engineering Decisions (ADRs)

- **[ADR 0001 — BIGINT IDR Money & Immutable Double-Entry Ledger](docs/adr/0001-big-int-and-immutable-ledger.md):** All money stored in `BIGINT` (zero floating point), append-only `ledger_entries` with continuous zero-sum invariant auditing, and consistent `ORDER BY id ASC FOR UPDATE` locking.
- **[ADR 0002 — Split Transactions & Transactional Outbox](docs/adr/0002-split-tx-and-transactional-outbox.md):** Never hold PostgreSQL locks across external HTTP calls; isolate retries/DLQ/reconciliation inside a dedicated `worker` binary using `FOR UPDATE SKIP LOCKED` and exponential backoff with jitter.
- **[ADR 0003 — Scaling Limits & Known Trade-offs (10x Roadmap)](docs/adr/0003-scaling-limits-and-known-tradeoffs.md):** Honest analysis of current bottlenecks (serial reconciliation, full-table ledger audit, per-item stock updates, broadcast SSE fanout, per-email login rate limit, missing `/metrics`) and concrete mitigations.

### Notable Correctness Guarantees
- **Auth Security:** Argon2 password hashing inside `tokio::task::spawn_blocking`, dummy-hash verification to mitigate login email-enumeration timing leaks, atomic Redis Lua CAS refresh-token rotation with family revocation on reuse, sliding-window rate limiting, and `jti` blacklisting.
- **Anti-Overselling & Zero Deadlocks:** Atomic conditional stock/balance updates (`WHERE stock >= qty`, `WHERE cached_balance >= amount`) plus consistent ascending lock ordering on `product_id` and `account_id`.
- **Two-Tier Cache & Fail-Open Redis:** `moka` L1 (3s, singleflight) + versioned L2 Redis keys (`products:v{n}:...`, O(1) `INCR` invalidation + Pub/Sub listener across instances) with `250ms` fail-open timeouts so unreachable Redis does not stall requests.
- **Safe Webhook Race Handling:** Raw-body HMAC-SHA256 verification using `subtle::ConstantTimeEq`, idempotent replay (`200 OK` if already `PAID`), guarded compensating rollback so checkout and `FAILED` webhooks never double-restore stock, and shared order event hub (`tokio::sync::broadcast`) feeding SSE clients.

---

## Verified Load Test (`k6`)

Executed locally against a **debug build** (`10 VUs`, `10s`, `k6/traffic_mix.js` — 70% `GET /api/products?q=lap`, 20% `GET /api/orders`, 10% `POST /api/checkout`):

| Metric | Result |
|---|---|
| Total Requests | `779` (`61.99 req/s`) |
| Error Rate (`http_req_failed`) | `0.00%` (`0 / 779`) |
| Checks Passed | `100.00%` (`778 / 778`) |
| Latency `avg` / `med` | `25.15 ms` / `4.26 ms` |
| Latency `p(90)` / `p(95)` | `48.92 ms` / `96.98 ms` |

---

## API Endpoints

Interactive OpenAPI documentation is served at **`/docs`** (Swagger UI).

| Domain | Method & Path | Highlights |
|---|---|---|
| Probes | `GET /healthz`, `GET /readyz` | Pure-memory liveness; DB + Redis + shutdown-flag readiness |
| Auth | `POST /api/auth/register` | Argon2id (`spawn_blocking`), partial unique index email |
| Auth | `POST /api/auth/login` | Sliding-window rate limit (`429`), timing-safe dummy verify, HttpOnly cookies |
| Auth | `POST /api/auth/refresh` | Atomic Lua CAS rotation + reuse revocation |
| Auth | `POST /api/auth/logout` | Redis `jti` blacklist + clear cookies |
| Users | `DELETE /api/users/me` | Soft delete + email anonymization + balance guard |
| Products | `GET /api/products` | Trigram search (`ILIKE` escaped), L1/L2 versioned cache, `ETag`/`304`, cursor pagination |
| Products | `PATCH /api/admin/products/{id}` | `AdminUser` RBAC + O(1) versioned cache invalidation |
| Orders | `POST /api/checkout` | `Idempotency-Key`, split tx, `CircuitBreaker`, guarded compensation |
| Orders | `GET /api/orders` | Anti-IDOR, batch `ANY($1)` (no N+1), `(created_at, id)` cursor + `snapshot_at` |
| Orders | `POST /api/orders/{id}/cancel` | Anti-IDOR, state machine, `If-Match` optimistic lock (`412`), stock restore |
| Orders | `GET /api/orders/{id}/stream` | Live SSE backed by shared Redis `psubscribe` + `broadcast` hub |
| Wallet | `GET /api/wallet` | Fast `cached_balance` + cursor-paginated immutable ledger entries |
| Wallet | `POST /api/wallet/transfer` | `Idempotency-Key`, lock ordering on `account_id`, double-entry ledger |
| Webhooks | `POST /api/webhooks/payment` | Raw-body HMAC-SHA256 (`ConstantTimeEq`), transactional outbox, key resolution |
| Mock | `POST /mock/gateway/charge`, `GET /mock/gateway/status/{order_id}` | Gated by `ENABLE_MOCK_GATEWAY` (defaults to `true` in debug, `false` in release) |

---

## Quick Start

### 1. Start Dependencies & Run Migrations
```bash
docker compose up -d
cp .env.example .env
sqlx migrate run
```
> **Note:** Local `docker-compose.yml` maps PostgreSQL to host port `5433` (`payvault` and `payvault_test` databases) and Redis to `6379`.

### 2. Run API & Worker
```bash
cargo run --bin api      # http://127.0.0.1:8080 (Swagger UI at /docs)
cargo run --bin worker   # separate process: outbox poller, reconciliation, ledger audit
```

### 3. Build Docker Image (API + Worker)
```bash
docker build -t payvault-api .
docker run --env-file .env -p 8080:8080 payvault-api api
docker run --env-file .env payvault-api worker
```

### 4. Verify (Formatting, Lints, Tests & Load Test)
```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --lib
cargo test --bin worker
cargo test --test integration
k6 run k6/traffic_mix.js
```

## CI
[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs `rustfmt`, `clippy -D warnings`, migrations, unit tests, and full integration tests against PostgreSQL 16 and Redis 7 service containers on every push and pull request.

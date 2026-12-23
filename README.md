# PayVault API

[![CI](https://github.com/herisusantoarismann/payvault-api/actions/workflows/ci.yml/badge.svg)](https://github.com/herisusantoarismann/payvault-api/actions/workflows/ci.yml)

A payments backend in **Rust** (`axum 0.8`, `sqlx 0.8`, PostgreSQL 16, Redis 7): product checkout through an external payment gateway, wallets on an append-only **double-entry ledger**, top-ups, transfers, signed webhooks, and a background worker that reconciles what the gateway left unclear.

The interesting part is not the endpoints. It is the failure handling around them:

- **A gateway call that times out is not a failure.** The charge may exist. Checkout leaves the order in `CREATING_PAYMENT` and the worker asks the gateway later, instead of releasing stock that might already be paid for.
- **Webhooks can arrive before the API sees the gateway's response**, twice, or concurrently. Every state change is a guarded transition on a locked row, so a late response never moves `PAID` back and a retried webhook never credits twice.
- **No PostgreSQL lock is held across an HTTP call.** Checkout is split into short transactions around the gateway call, with guarded compensation.
- **Lock ordering is explicit**, so concurrent checkouts, cancels, transfers, and webhooks do not deadlock.

Each of these is covered by an integration test against real PostgreSQL and Redis ([see below](#what-the-tests-prove)).

---

## Contents

- [Architecture](#architecture)
- [How money moves](#how-money-moves)
- [What the tests prove](#what-the-tests-prove)
- [Quick start](#quick-start)
- [Five-minute demo](#five-minute-demo)
- [API](#api)
- [Project layout](#project-layout)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Load test](#load-test)

---

## Architecture

Two binaries share one library crate: a stateless `api` that can run as many replicas, and a `worker` for everything that must not block a request.

```mermaid
flowchart LR
    Client["Client / Browser"] -->|HTTP + HttpOnly cookies| API["api (Axum + Tower)"]
    Client -.->|SSE /api/orders/:id/stream| API
    GW["Payment gateway (or built-in mock)"] -->|HMAC-signed webhook| API

    API -->|short transactions| PG[("PostgreSQL 16")]
    API -->|cache, rate limits, pub/sub| RD[("Redis 7")]
    API -->|charge: 5s timeout + circuit breaker| GW

    Worker["worker"] -->|"outbox (SKIP LOCKED), ledger audit"| PG
    Worker -->|status probe for stale orders| GW
    Worker -->|order and cache events| RD
```

The worker runs two independent loops, so a slow reconciliation pass never delays receipt delivery:

| Loop | Every | Does |
|---|---|---|
| Outbox | 2 s | Drains `outbox_events` in batches of 50 (leased with `FOR UPDATE SKIP LOCKED`, fenced by attempt count), retries with backoff, moves poison events to `DEAD` |
| Cron | 60 s | Reconciles orders stuck in `CREATING_PAYMENT` / `WAITING_PAYMENT` with the gateway (8 in parallel), expires idempotency keys, prunes sent events, audits the ledger incrementally |

### Checkout across an unreliable gateway

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant DB as PostgreSQL
    participant G as Gateway
    participant W as Worker

    C->>A: POST /api/checkout (Idempotency-Key)
    A->>DB: Tx 1: lock user (shared) and products (id ASC),<br/>reserve stock, insert order CREATING_PAYMENT
    A->>G: POST /charge (no DB transaction open)
    alt 200 with payment link
        A->>DB: Tx 2: CREATING_PAYMENT -> WAITING_PAYMENT<br/>(only if still CREATING_PAYMENT), complete key
        A-->>C: 201 + payment_url (or PAID if the webhook won the race)
    else Definite failure (4xx, connection refused, breaker open)
        A->>DB: Compensate only if still CREATING_PAYMENT:<br/>FAILED, restore stock once, fail key
        A-->>C: 400 / 503
    else Ambiguous (timeout, 5xx, unreadable body)
        Note over A,DB: Charge may exist: keep stock reserved,<br/>key stays PROCESSING
        A-->>C: 503
        W->>G: GET /status/{order_id}
        W->>DB: PAID (+ receipt) or FAILED/EXPIRED (+ restore stock),<br/>resolve the idempotency key
    end
```

---

## How money moves

All amounts are whole rupiah in `BIGINT`. Balances change only together with `ledger_entries`, an append-only table where every transaction sums to zero.

| Flow | Ledger entries (same DB transaction) |
|---|---|
| Top-up paid | `SYSTEM_CLEARING −amount` (`TOPUP_OUT`), `USER_WALLET +amount` (`TOPUP_IN`) |
| Transfer | sender `−amount` (`TRANSFER_OUT`), recipient `+amount` (`TRANSFER_IN`) |

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant G as Gateway
    participant DB as PostgreSQL

    C->>A: POST /api/wallet/topups {amount} (Idempotency-Key)
    A->>DB: insert top-up PENDING
    A->>G: charge(reference = top-up id)
    A-->>C: 201 + payment_url
    G->>A: webhook PAID (HMAC-signed)
    A->>DB: one transaction: lock top-up row, lock accounts (id ASC),<br/>post both ledger entries, top-up SUCCEEDED
```

Rules that keep this correct under concurrency:

- **Wallets cannot go negative**: the debit is `UPDATE ... WHERE cached_balance >= amount`, backed by a `CHECK` constraint.
- **Accounts are locked in ascending id order** in every flow, so two opposite transfers cannot deadlock.
- **The `users` row is a per-user lock.** Account deletion takes it `FOR UPDATE` and refuses while a balance, a pending top-up, or an unpaid order exists. Top-up, checkout, and transfer take it `FOR SHARE`, so they cannot slip in between that check and the delete.
- **The worker re-checks the ledger** incrementally from a checkpoint: total sum and every touched transaction must be zero.

---

## What the tests prove

`cargo test` runs unit tests plus `tests/integration.rs`, which starts the real router against PostgreSQL and Redis. Several of these tests were confirmed to fail when the guard they cover is removed.

| Guarantee | Integration test |
|---|---|
| 20 concurrent buyers never oversell stock | `checkout_concurrency_prevents_overselling` |
| Opposite lock orders do not deadlock | `checkout_reverse_order_causes_zero_deadlocks`, `wallet_transfer_keeps_ledger_sum_zero_and_prevents_deadlock` |
| Same key replays; same key with another body is `422` | `checkout_idempotency_replay_and_422_on_different_payload` |
| A `FAILED` webhook racing checkout restores stock exactly once | `webhook_failed_during_checkout_does_not_double_restore_stock` |
| A `PAID` webhook before the gateway response is never undone | `webhook_paid_before_gateway_response_keeps_order_paid` |
| A timed-out checkout is settled by the webhook or the worker | `webhook_paid_resolves_idempotency_key_after_ambiguous_checkout`, `reconcile_stale_orders_resolves_paid_and_missing_orders` |
| 5 concurrent `PAID` webhooks credit a top-up once; ledger sums to zero | `topup_paid_webhook_credits_wallet_once_with_balanced_ledger` |
| Wrong amount, and `PAID` after `EXPIRED`, are rejected | `topup_webhook_rejects_wrong_amount_and_paid_after_expiry` |
| Account deletion waits for, or blocks, money in flight | `delete_account_is_blocked_while_topup_or_order_is_unpaid`, `topup_started_during_account_deletion_waits_and_is_rejected` |
| Forged webhook signatures are rejected | `webhook_rejects_fake_hmac_and_records_outbox_on_paid` |
| Users cannot read or cancel each other's orders, streams, wallets | `anti_idor_on_orders_cancel_stream_and_wallet` |
| Reused refresh token revokes the whole token family | `refresh_token_rotation_and_reuse_revokes_family` |
| Rate limits hold, even with a spoofed `X-Forwarded-For` | `login_rate_limit_blocks_sixth_attempt`, `register_ip_rate_limit_ignores_spoofed_forwarded_for` |
| Stale `If-Match` is rejected; cancel restores stock | `cancel_order_enforces_if_match_and_restores_stock` |
| The outbox drains a backlog larger than one batch | `drain_outbox_processes_backlog_larger_than_one_batch` |

CI ([`ci.yml`](.github/workflows/ci.yml)) runs `rustfmt`, `clippy -D warnings`, migrations, a check that the `.sqlx` offline query cache matches the code, and all tests against PostgreSQL 16 and Redis 7 service containers.

---

## Quick start

Requirements: Docker. For local development also Rust (stable) and `sqlx-cli` (`cargo install sqlx-cli --no-default-features --features rustls,postgres`).

### Option A: everything in Docker

```bash
docker compose up -d --build        # postgres, redis, api (runs migrations), worker
docker exec -i payvault-postgres psql -U payvault -d payvault < scripts/seed.sql
```

The API is on <http://127.0.0.1:8080>, with Swagger UI at <http://127.0.0.1:8080/docs>. The worker starts once the API reports healthy.

### Option B: run the binaries locally

```bash
docker compose up -d postgres redis
cp .env.example .env

sqlx migrate run                                    # dev database
sqlx migrate run --database-url "$DATABASE_TEST_URL"   # test database (export it from .env first)
docker exec -i payvault-postgres psql -U payvault -d payvault < scripts/seed.sql

cargo run --bin api       # http://127.0.0.1:8080, Swagger UI at /docs
cargo run --bin worker    # in a second terminal
```

PostgreSQL is published on host port `5433` (databases `payvault` and `payvault_test`), Redis on `6379` (db 0 for dev, db 1 for tests).

### Checks

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test                # needs the containers and the migrated test database
```

Queries are checked at compile time against the database. Without a database, build with `SQLX_OFFLINE=true`; after changing a query, refresh the cache with `cargo sqlx prepare -- --all-targets` and commit `.sqlx/`.

---

## Five-minute demo

With the API running and products seeded:

```bash
./scripts/demo.sh         # needs curl, jq, openssl
```

[`scripts/demo.sh`](scripts/demo.sh) registers two users, tops up a wallet, sends the gateway's `PAID` webhook twice to show it is credited once, transfers money, prints the ledger, then checks out a product and pays for it. It takes `WEBHOOK_HMAC_SECRET` from the environment or `.env` and signs the webhooks itself, the same way a gateway would:

```bash
BODY='{"reference_id":"<top-up or order id>","event":"PAID","amount":500000}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$WEBHOOK_HMAC_SECRET" | awk '{print $NF}')
curl -X POST http://127.0.0.1:8080/api/webhooks/payment \
  -H 'Content-Type: application/json' -H "X-Signature: $SIG" -d "$BODY"
```

To try requests by hand, use Swagger UI at `/docs` or [`api.http`](api.http) (VS Code REST Client). Admin endpoints need a user promoted in SQL: `UPDATE users SET role = 'ADMIN' WHERE email = '...';` then log in again.

---

## API

Full schema at `/docs` (OpenAPI via `utoipa`). Every `POST` that creates something takes an `Idempotency-Key` (UUID).

| Area | Endpoint | Notes |
|---|---|---|
| Probes | `GET /healthz`, `GET /readyz` | Liveness; readiness checks DB, Redis, and the shutdown flag |
| Auth | `POST /api/auth/register` | Argon2id on a blocking thread; 10/min per IP |
| Auth | `POST /api/auth/login` | HttpOnly cookies; 20/min per IP and 5/min per email; constant-time on unknown emails |
| Auth | `POST /api/auth/refresh` | Atomic rotation in Redis (Lua); reuse revokes the token family |
| Auth | `POST /api/auth/logout` | Blacklists the access token `jti` |
| Users | `DELETE /api/users/me` | Soft delete; refused (`409`) while money is in flight |
| Products | `GET /api/products` | Trigram search, cursor pagination, two-tier cache (in-process + Redis), `ETag` / `304` |
| Products | `PATCH /api/admin/products/{id}` | Admin only; invalidates caches on every replica |
| Orders | `POST /api/checkout` | Up to 100 items; `expected_total` guards against price changes |
| Orders | `GET /api/orders` | Keyset pagination with a stable snapshot; no N+1 |
| Orders | `POST /api/orders/{id}/cancel` | `If-Match` optimistic locking (`412`); restores stock |
| Orders | `GET /api/orders/{id}/stream` | Server-sent events for status changes, fanned out across replicas via Redis |
| Wallet | `GET /api/wallet` | Balance and paginated ledger entries |
| Wallet | `POST /api/wallet/transfer` | Double-entry, ordered account locks |
| Wallet | `POST /api/wallet/topups`, `GET /api/wallet/topups/{id}` | Gateway payment link; credited by the `PAID` webhook |
| Webhooks | `POST /api/webhooks/payment` | HMAC-SHA256 over the raw body (constant-time compare); routes by `reference_id` to a top-up or an order |
| Mock gateway | `POST /mock/gateway/charge`, `GET /mock/gateway/status/{reference_id}` | Only when `ENABLE_MOCK_GATEWAY` is on (default in debug builds). `MOCK_GATEWAY_MODE=fail\|slow` simulates outages |

Client IPs for rate limiting come from the TCP peer. `X-Forwarded-For` is honoured only from proxies listed in `TRUSTED_PROXIES`.

---

## Project layout

```text
src/
├── bin/api.rs, bin/worker.rs   entry points (graceful shutdown, container healthcheck)
├── lib.rs                      router, middleware stack, OpenAPI
├── config.rs                   env config, validated at startup (secrets redacted in Debug)
├── domain.rs                   shared enums stored as text in PostgreSQL
├── routes/                     HTTP handlers: auth, products, orders, wallet, top-ups, webhooks
├── services/                   payment gateway client, worker jobs
├── infra/                      idempotency, circuit breaker, cache, HMAC, cursors, SSE hub
└── middleware/                 auth extractors, rate limiting, request id
migrations/                     schema, constraints, indexes
tests/integration.rs            end-to-end tests against PostgreSQL and Redis
docs/adr/                       architecture decision records
k6/                             load test
scripts/                        DB init, demo seed, demo script
```

---

## Design decisions and trade-offs

- [ADR 0001: BIGINT money and an immutable double-entry ledger](docs/adr/0001-big-int-and-immutable-ledger.md)
- [ADR 0002: split transactions and the transactional outbox](docs/adr/0002-split-tx-and-transactional-outbox.md)
- [ADR 0003: scaling limits, known trade-offs, and the roadmap](docs/adr/0003-scaling-limits-and-known-tradeoffs.md)

Known limits, written down in ADR 0003 rather than hidden:

- Paid **orders are not posted to the ledger yet**; only top-ups and transfers are.
- **Every top-up updates the single `SYSTEM_CLEARING` row**, which serializes top-ups. The fix is a sharded clearing account.
- A `PAID` event for an order or top-up that already expired is rejected; a real integration needs a refund or manual-review path.
- The **incremental ledger audit** can miss an entry whose transaction commits out of id order after the 5-second window.
- Webhook signatures do not cover a timestamp, so there is no replay window.
- No `/metrics` endpoint yet.

---

## Load test

[`k6/traffic_mix.js`](k6/traffic_mix.js) mixes 70% product search, 20% order listing, and 10% checkout:

```bash
k6 run k6/traffic_mix.js                         # defaults: 10 VUs, 10s, http://127.0.0.1:8080
k6 run -e VUS=50 -e DURATION=2m k6/traffic_mix.js
```

Smoke run on a developer laptop against a **debug** build (10 VUs, 10 s): 779 requests, 0% errors, p95 97 ms. A debug build over 10 seconds says little about capacity; treat it as a functional check, not a benchmark.

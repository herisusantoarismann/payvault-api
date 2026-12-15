# PayVault API — Self-Study Build Guidelines (Rust + Postgres + Redis)

Panduan ini dirancang supaya **lo ngoding sendiri dari nol** sambil langsung mempraktikkan seluruh konsep **Mid-Senior hingga Senior Backend** yang udah kita pelajari—plus otomatis punya **Dokumentasi API Interaktif (pengganti Postman!)**.

---

## 0. Solusi Dokumentasi API + Pengganti Postman

Di Rust (`axum`), pakai crate **`utoipa`** + **`utoipa-swagger-ui`** (atau **`utoipa-scalar`**):

1. Setiap kali lo nambah `#[derive(ToSchema)]` di struct dan `#[utoipa::path(...)]` di handler Axum, dokumentasi **OpenAPI 3.0** langsung ter-generate otomatis dari kode Rust-nya.
2. Begitu server jalan di `http://localhost:8080/docs`, lo buka browser $\rightarrow$ muncul tampilan interaktif lengkap dengan tombol **"Try it out"** buat ngetes semua endpoint, isi JSON body, header (`Idempotency-Key`, `If-Match`, `If-None-Match`), dan kirim cookie **tanpa perlu install Postman**.

**Alternatif tambahan tanpa Postman:**

- Pakai file [`api.http`](./api.http) di repo ini dengan extension **REST Client** di VS Code / Cursor (tinggal klik tulisan _"Send Request"_ di atas tiap endpoint!).
- Atau pakai `curl.exe` bawaan Windows di PowerShell.

---

## 1. Struktur Folder yang Disarankan (Modular Monolith + Dedicated Worker)

```text
payvault-api/
├── Cargo.toml                  # Dependencies & definisi 2 binary (api & worker)
├── docker-compose.yml          # Postgres 16 (Dev & Test) + Redis 7
├── .env.example
├── api.http                    # Koleksi test request (pengganti Postman)
├── migrations/                 # File SQL migration (dijalankan via sqlx-cli)
├── docs/adr/                   # Catatan Architecture Decision Records
├── src/
│   ├── lib.rs                  # Shared modules agar bisa di-import oleh api, worker, & tests/
│   ├── config.rs               # Load .env, koneksi DB Pool & Redis
│   ├── error.rs                # AppError enum -> HTTP status (400..503) + JSON seragam
│   ├── middleware/
│   │   ├── request_id.rs       # X-Request-Id (Correlation ID) + JSON tracing log
│   │   ├── auth.rs             # Baca & verifikasi HttpOnly cookie + cek blacklist jti di Redis
│   │   └── rate_limit.rs       # Sliding Window Rate Limiter pakai Redis Lua Script
│   ├── infra/
│   │   ├── cache.rs            # L1 RAM (moka) -> L2 Redis -> Singleflight -> Fail-Open
│   │   ├── circuit_breaker.rs  # CLOSED -> OPEN -> HALF-OPEN untuk API eksternal
│   │   └── hmac.rs             # Verifikasi & tanda tangan HMAC-SHA256 (timing-safe)
│   ├── routes/
│   │   ├── health.rs           # GET /healthz (Liveness) & GET /readyz (Readiness)
│   │   ├── auth.rs             # Register, Login, Refresh Rotation, Logout, Soft Delete
│   │   ├── products.rs         # List + Search pg_trgm + Detail + ETag 304
│   │   ├── checkout.rs         # Idempotency + Consistent Lock + Tx#1 -> Gateway -> Tx#2
│   │   ├── orders.rs           # List Cursor Pagination + Cancel (IDOR + If-Match) + SSE
│   │   ├── wallet.rs           # Top-up + Transfer + Immutable Double-Entry Ledger
│   │   └── webhooks.rs         # Webhook Payment Gateway + State Machine + Outbox
│   └── bin/
│       ├── api.rs              # Entrypoint HTTP Server (Axum + Swagger + Graceful Shutdown)
│       └── worker.rs           # Entrypoint Worker Terpisah (Outbox Poller, DLQ, Cron Reconcile)
└── tests/                      # Integration Tests (DB & Redis asli + Stress test concurrency)
```

---

## 2. Daftar Crate `Cargo.toml` yang Direkomendasikan

```toml
[package]
name = "payvault-api"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "api"
path = "src/bin/api.rs"

[[bin]]
name = "worker"
path = "src/bin/worker.rs"

[dependencies]
axum = { version = "0.7", features = ["macros"] }
tokio = { version = "1", features = ["full"] }
tower = "0.5"
tower-http = { version = "0.6", features = ["cors", "trace", "request-id", "timeout"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
sqlx = { version = "0.8", features = ["runtime-tokio", "postgres", "uuid", "chrono", "macros"] }
redis = { version = "0.27", features = ["tokio-comp", "connection-manager"] }
moka = { version = "0.12", features = ["future"] }   # L1 In-Memory LRU Cache
uuid = { version = "1", features = ["v4", "serde"] }
chrono = { version = "0.4", features = ["serde"] }
argon2 = "0.5"                                       # Hash password aman
jsonwebtoken = "9"                                   # Access/Refresh JWT
sha2 = "0.10"                                        # Payload hash SHA-256
hmac = "0.12"                                        # Webhook HMAC-SHA256
hex = "0.4"
subtle = "2.6"                                       # Constant-time comparison (anti timing attack)
reqwest = { version = "0.12", features = ["json"] }  # Call API eksternal + timeout
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["json", "env-filter"] }
dotenvy = "0.15"
thiserror = "2"
utoipa = { version = "5", features = ["axum_extras", "chrono", "uuid"] }
utoipa-swagger-ui = { version = "8", features = ["axum"] }
```

_(Install tool migrasi SQLX sekali saja di terminal: `cargo install sqlx-cli --no-default-features --features postgres`)_

---

## 3. Desain Tabel Database (`migrations/`)

> **Aturan Keras Schema:**
>
> - Semua kolom uang pakai **`BIGINT`** (bukan `FLOAT`/`DOUBLE`).
> - Semua kolom waktu pakai **`TIMESTAMPTZ`** (selalu UTC).
> - Index dibuat eksplisit pada Foreign Key, kolom filter `WHERE`, dan `ORDER BY`.

1. **`users`**
    - `id UUID PK`, `email TEXT NOT NULL`, `password_hash TEXT NOT NULL`, `role TEXT DEFAULT 'USER'`, `deleted_at TIMESTAMPTZ NULL`, `created_at TIMESTAMPTZ`
    - **Partial Unique Index:** `CREATE UNIQUE INDEX users_active_email_idx ON users(email) WHERE deleted_at IS NULL;`
2. **`products`**
    - `id SERIAL PK` (atau `INT`), `name TEXT NOT NULL`, `price_idr BIGINT NOT NULL CHECK (price_idr >= 0)`, `stock INT NOT NULL CHECK (stock >= 0)`, `version INT NOT NULL DEFAULT 1`, `updated_at TIMESTAMPTZ`
    - **GIN Trigram Index:** `CREATE EXTENSION IF NOT EXISTS pg_trgm;` + `CREATE INDEX products_name_trgm_idx ON products USING GIN (name gin_trgm_ops);`
3. **`orders`**
    - `id UUID PK`, `user_id UUID FK -> users(id)` (**tanpa `ON DELETE CASCADE`!**), `total_amount BIGINT NOT NULL`, `status TEXT NOT NULL` (`CREATING_PAYMENT`, `WAITING_PAYMENT`, `PAID`, `FAILED`, `CANCELLED`, `EXPIRED`), `payment_url TEXT NULL`, `version INT NOT NULL DEFAULT 1`, `created_at TIMESTAMPTZ`, `updated_at TIMESTAMPTZ`
    - **Composite Index:** `CREATE INDEX orders_user_created_idx ON orders(user_id, created_at DESC, id DESC);`
4. **`order_items`**
    - `id UUID PK`, `order_id UUID FK -> orders(id)`, `product_id INT FK -> products(id)`, `qty INT NOT NULL CHECK (qty > 0)`, `unit_price BIGINT NOT NULL`
    - **Index FK:** `CREATE INDEX order_items_order_id_idx ON order_items(order_id);`
5. **`idempotency_keys`**
    - `key TEXT PRIMARY KEY`, `user_id UUID NOT NULL`, `payload_hash TEXT NOT NULL`, `status TEXT NOT NULL` (`PROCESSING`, `COMPLETED`, `FAILED`), `response_code INT`, `response_body JSONB`, `expires_at TIMESTAMPTZ`
6. **`accounts`** _(Dompet User & Akun Sistem untuk Double-Entry)_
    - `id UUID PK`, `user_id UUID NULL` (NULL untuk akun sistem seperti `SYSTEM_CLEARING` / `MERCHANT_ESCROW`), `account_type TEXT NOT NULL`, `cached_balance BIGINT NOT NULL DEFAULT 0`
7. **`ledger_entries`** _(Immutable Append-Only! Jangan pernah `UPDATE` / `DELETE`!)_
    - `id BIGSERIAL PK`, `transaction_id UUID NOT NULL`, `account_id UUID FK -> accounts(id)`, `amount BIGINT NOT NULL` (positif kredit / negatif debit; total per `transaction_id` wajib `= 0`), `entry_type TEXT NOT NULL`, `reference_id TEXT`, `created_at TIMESTAMPTZ`
    - **Index:** `(account_id, created_at DESC)` dan `(transaction_id)`
8. **`outbox_events`** _(Transactional Outbox)_
    - `id UUID PK`, `event_type TEXT NOT NULL`, `payload JSONB NOT NULL`, `queue_tier TEXT NOT NULL DEFAULT 'critical'` (`critical` vs `bulk`), `status TEXT NOT NULL DEFAULT 'PENDING'` (`PENDING`, `SENT`, `DEAD`), `attempts INT NOT NULL DEFAULT 0`, `next_retry_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ`

---

## 4. Daftar Lengkap API & Tahapan Pengerjaan

### FASE 1 — Fondasi, Probes & Auth Security

| Method & Path             | Tugas & Konsep yang Dipraktikkan                                                                                                                                    |
| :------------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET /healthz`            | **Liveness Probe:** Langsung return `200 { "status": "alive" }` dari memori. **DILARANG** cek DB/Redis di sini!                                                     |
| `GET /readyz`             | **Readiness Probe:** Cek `SELECT 1` DB + Redis `PING` + flag `is_shutting_down` (`SIGTERM`). Jika gagal return `503`.                                               |
| `GET /docs`               | **Swagger UI (`utoipa`):** Dokumentasi otomatis + tombol "Try it out" pengganti Postman.                                                                            |
| `POST /api/auth/register` | Hash password (`argon2`), simpan email lowercase, buat row `accounts` awal, tangkap error duplicate `23505` -> `409`.                                               |
| `POST /api/auth/login`    | **Sliding Window Rate Limit (Redis Lua)** max 5x/60s. Buat `access_token` (15m, punya `jti`) + `refresh_token` (7d) di **`HttpOnly; Secure; SameSite=Lax` Cookie**. |
| `POST /api/auth/refresh`  | **Refresh Token Rotation:** Token lama langsung hangus; jika token lama dipakai lagi -> curiga pencurian -> cabut sesi!                                             |
| `POST /api/auth/logout`   | Masukkan `jti` access token ke **Redis Blacklist** (TTL sisa umur token) + hapus refresh token + clear cookie.                                                      |
| `DELETE /api/users/me`    | **Soft Delete + Anonimisasi:** Set `deleted_at = NOW()`, tidak menghapus `orders`/`ledger_entries` (anti `ON DELETE CASCADE`).                                      |

**Checklist Uji Fase 1:**

- Daftar $\rightarrow$ Hapus akun (`DELETE /api/users/me`) $\rightarrow$ Daftar lagi pakai email yang sama $\rightarrow$ harus **SUKSES** (berkat Partial Unique Index)!
- Hit `/api/auth/login` 6x dalam 10 detik $\rightarrow$ ke-6 wajib kena **`429 Too Many Requests`**.
- Logout lalu pakai cookie lama hit endpoint terproteksi $\rightarrow$ wajib **`401 Unauthorized`**.

---

### FASE 2 — Katalog, Checkout Anti-Race & Orders

| Method & Path                   | Tugas & Konsep yang Dipraktikkan                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| :------------------------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/products`             | Support `?q=lap` (**`pg_trgm` `ILIKE '%...%'`**). Pakai **L1 (`moka` 3s) $\rightarrow$ L2 Redis + Singleflight** + **Fail-Open** jika Redis mati. Tambah header **`ETag`** & cek **`If-None-Match` (`304`)**.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `PATCH /api/admin/products/:id` | Update harga/stok di DB, hapus cache Redis, dan publish invalidation ke **Redis Pub/Sub** untuk membersihkan L1 di instance lain!                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `POST /api/checkout`            | **Endpoint Inti!** Header wajib: `Idempotency-Key` (UUID). Body: `{ items: [{ productId, qty }], expectedTotal }` (JANGAN terima `userId` atau `price` dari body!).<br>1. Cek Idempotency (`SET NX` Redis, fallback `INSERT` DB `UNIQUE`, simpan `SHA-256` payload hash; beda payload -> `422`, masih jalan -> `409`).<br>2. **Consistent Lock Ordering:** Sort `items` by `productId` ASC.<br>3. **Tx #1:** Atomic `WHERE stock >= qty`, hitung `total` dari DB (jika beda dengan `expectedTotal` -> `409`), buat order `CREATING_PAYMENT` $\rightarrow$ `COMMIT`.<br>4. **Di luar Tx:** Call Mock Gateway (`timeout 5s` + **Circuit Breaker** + cek `status().is_success()`).<br>5. **Tx #2:** Update `WAITING_PAYMENT` + `payment_url` (atau **Compensating Tx** `FAILED` + balikin stok jika gateway pasti gagal). |
| `GET /api/orders`               | **Anti-IDOR** (`WHERE user_id = $1`), **No N+1** (`JOIN` / `WHERE order_id = ANY($1)`), **Cursor Pagination** (`?cursor=...&snapshot_at=...`), SARGable date filter (`created_at >= $1 AND created_at < $2`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `POST /api/orders/:id/cancel`   | Cek **IDOR** (`user_id`), cek **State Machine** (hanya boleh jika `WAITING_PAYMENT`), cek header **`If-Match`** (**Optimistic Lock `version`** -> beda versi balas `412 Precondition Failed`). Kembalikan stok + `version + 1`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |

**Checklist Uji Fase 2:**

- Jalankan 20 request `POST /api/checkout` bersamaan saat stok = 2 $\rightarrow$ tepat 2 sukses, 18 ditolak `400`, stok akhir `0` (tidak pernah minus!).
- Checkout 2 barang dengan urutan terbalik `[A: 5, B: 12]` vs `[B: 12, A: 5]` bersamaan $\rightarrow$ **0 Deadlock**!
- Matikan container Redis (`docker stop ...`) $\rightarrow$ `GET /api/products` tetap jalan (Fail-Open), `POST /api/checkout` tetap aman anti double-click lewat Postgres `UNIQUE`!

---

### FASE 3 — Wallet Ledger, Webhook, Worker & SSE

| Method & Path                | Tugas & Konsep yang Dipraktikkan                                                                                                                                                                                                                                                                                                          |
| :--------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/wallet`            | Baca `cached_balance` (cepat 1ms) + daftar mutasi `ledger_entries` (Cursor Pagination).                                                                                                                                                                                                                                                   |
| `POST /api/wallet/transfer`  | Transfer saldo antar-user: **Consistent Lock Ordering** pada `account_id` + potong `cached_balance` dulu + catat **2 baris `ledger_entries` berpasangan (`-amount` & `+amount`)** dengan `transaction_id` sama.                                                                                                                           |
| `POST /api/webhooks/payment` | Verifikasi **HMAC-SHA256** (`subtle::ConstantTimeEq`) dari header `X-Signature`. Cek **State Machine** (`if status == PAID return 200`). Di 1 `$transaction`: ubah order `PAID` + catat **Transactional Outbox** (`SEND_RECEIPT`, queue `critical`) + publish event ke **Redis Pub/Sub**.                                                 |
| `GET /api/orders/:id/stream` | **SSE (`text/event-stream`)** subscribe ke Redis Pub/Sub untuk push status `PAID` live ke browser (wajib cek IDOR pemilik order + cleanup saat client putus!).                                                                                                                                                                            |
| `src/bin/worker.rs`          | **Binary terpisah (Bulkhead!):**<br>1. Poll `outbox_events` (`critical` lebih prioritas dari `bulk`), jalankan dengan **Exponential Backoff + Jitter**, gagal >5x masuk status `DEAD` (**DLQ**).<br>2. Cron cek order `WAITING_PAYMENT` > 10 menit ke Mock Gateway (**Reconciliation**).<br>3. Cron audit cek `SUM(ledger_entries) == 0`. |

---

### FASE 4 — Automated Testing, Load Test & Senior Docs

1. **Integration Tests (`cargo test`)**: Menggunakan DB & Redis test asli (`TRUNCATE ... RESTART IDENTITY CASCADE` tiap test), meliputi stress test concurrency, anti-IDOR, replay idempotency beda payload (`422`), HMAC palsu (`401`), dan ledger balance `=== 0`.
2. **Load Test (`k6`)**: Buat 1 file `k6/traffic_mix.js` (70% browse products, 20% orders, 10% checkout) dan cek `EXPLAIN (ANALYZE, BUFFERS)` di `psql`.
3. **2 Dokumen ADR (`docs/adr/`)**:
    - `0001-big-int-and-immutable-ledger.md`
    - `0002-split-tx-and-transactional-outbox.md`

---

## 5. Cara Menjawab Pertanyaan Saat Belajar Rust

Kalau nanti di tengah jalan lo bingung soal Rust (misal: _ownership/borrowing_, `Arc<AppState>`, `Result`/`?`, atau syntax `sqlx`), tanya aja langsung dengan potongan kode lo—jangan suruh AI langsung nulis semuanya kalau lo belum paham baris per barisnya!

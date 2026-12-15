-- PayVault API initial schema
-- Rules:
--   * Money columns use BIGINT (IDR, no floating point)
--   * Timestamps use TIMESTAMPTZ (UTC)
--   * Explicit indexes on FKs, WHERE filters, and ORDER BY columns

CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- 1. Users (Soft Delete via deleted_at + Partial Unique Index on active email)
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'USER',
    deleted_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX users_active_email_idx
    ON users (email)
    WHERE deleted_at IS NULL;

-- 2. Products (Optimistic locking via version + pg_trgm search index)
CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    price_idr BIGINT NOT NULL CHECK (price_idr >= 0),
    stock INT NOT NULL CHECK (stock >= 0),
    version INT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX products_name_trgm_idx
    ON products USING GIN (name gin_trgm_ops);

-- 3. Orders (No ON DELETE CASCADE on user_id to preserve financial audit trail)
CREATE TABLE orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id),
    total_amount BIGINT NOT NULL CHECK (total_amount >= 0),
    status TEXT NOT NULL CHECK (
        status IN (
            'CREATING_PAYMENT',
            'WAITING_PAYMENT',
            'PAID',
            'FAILED',
            'CANCELLED',
            'EXPIRED'
        )
    ),
    payment_url TEXT NULL,
    version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX orders_user_created_idx
    ON orders (user_id, created_at DESC, id DESC);

CREATE INDEX orders_status_created_idx
    ON orders (status, created_at)
    WHERE status = 'WAITING_PAYMENT';

-- 4. Order Items
CREATE TABLE order_items (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(id),
    product_id INT NOT NULL REFERENCES products(id),
    qty INT NOT NULL CHECK (qty > 0),
    unit_price BIGINT NOT NULL CHECK (unit_price >= 0)
);

CREATE INDEX order_items_order_id_idx
    ON order_items (order_id);

CREATE INDEX order_items_product_id_idx
    ON order_items (product_id);

-- 5. Idempotency Keys
CREATE TABLE idempotency_keys (
    key TEXT PRIMARY KEY,
    user_id UUID NOT NULL,
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PROCESSING', 'COMPLETED', 'FAILED')),
    response_code INT NULL,
    response_body JSONB NULL,
    expires_at TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '24 hours')
);

CREATE INDEX idempotency_keys_expires_at_idx
    ON idempotency_keys (expires_at);

-- 6. Accounts (User wallets & system accounts like SYSTEM_CLEARING / MERCHANT_ESCROW)
CREATE TABLE accounts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NULL REFERENCES users(id),
    account_type TEXT NOT NULL,
    cached_balance BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX accounts_user_id_idx
    ON accounts (user_id);

CREATE UNIQUE INDEX accounts_user_type_unique_idx
    ON accounts (user_id, account_type)
    WHERE user_id IS NOT NULL;

CREATE UNIQUE INDEX accounts_system_type_unique_idx
    ON accounts (account_type)
    WHERE user_id IS NULL;

-- 7. Ledger Entries (Immutable append-only double-entry ledger; never UPDATE/DELETE)
CREATE TABLE ledger_entries (
    id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL REFERENCES accounts(id),
    amount BIGINT NOT NULL CHECK (amount <> 0),
    entry_type TEXT NOT NULL,
    reference_id TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX ledger_entries_account_created_idx
    ON ledger_entries (account_id, created_at DESC, id DESC);

CREATE INDEX ledger_entries_transaction_id_idx
    ON ledger_entries (transaction_id);

-- 8. Transactional Outbox Events
CREATE TABLE outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    queue_tier TEXT NOT NULL DEFAULT 'critical' CHECK (queue_tier IN ('critical', 'bulk')),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SENT', 'DEAD')),
    attempts INT NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX outbox_events_poll_idx
    ON outbox_events (queue_tier, next_retry_at, created_at)
    WHERE status = 'PENDING';

-- Prevent user wallets from ever going negative while allowing system clearing accounts (< 0).
ALTER TABLE accounts
    ADD CONSTRAINT accounts_user_balance_non_negative
    CHECK (user_id IS NULL OR cached_balance >= 0);

-- Track order_id and created_at on idempotency_keys so reconciliation & expiry cleanup can resolve stuck PROCESSING keys.
ALTER TABLE idempotency_keys
    ADD COLUMN order_id UUID NULL,
    ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE INDEX idempotency_keys_order_id_idx
    ON idempotency_keys (order_id)
    WHERE order_id IS NOT NULL;

CREATE INDEX idempotency_keys_processing_created_idx
    ON idempotency_keys (created_at)
    WHERE status = 'PROCESSING';

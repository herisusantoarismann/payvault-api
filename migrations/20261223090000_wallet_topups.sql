-- Wallet top-ups funded through the payment gateway.
-- A PENDING row is created before the gateway charge; the payment webhook moves it to a
-- terminal status and, on success, posts SYSTEM_CLEARING -> USER_WALLET ledger entries.
CREATE TABLE wallet_topups (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id),
    account_id UUID NOT NULL REFERENCES accounts(id),
    amount BIGINT NOT NULL CHECK (amount > 0),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
        status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'EXPIRED')
    ),
    payment_url TEXT NULL,
    ledger_transaction_id UUID NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- A succeeded top-up must point at its ledger transaction, and only then.
    CONSTRAINT wallet_topups_ledger_tx_matches_status CHECK (
        (status = 'SUCCEEDED') = (ledger_transaction_id IS NOT NULL)
    )
);

CREATE INDEX wallet_topups_user_created_idx
    ON wallet_topups (user_id, created_at DESC);

-- System accounts must exist for funding flows; user_id IS NULL marks a system account.
INSERT INTO accounts (user_id, account_type, cached_balance)
VALUES (NULL, 'SYSTEM_CLEARING', 0)
ON CONFLICT (account_type) WHERE user_id IS NULL DO NOTHING;

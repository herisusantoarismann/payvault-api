DROP INDEX IF EXISTS orders_status_created_idx;

CREATE INDEX orders_status_created_idx
    ON orders (status, created_at)
    WHERE status IN ('WAITING_PAYMENT', 'CREATING_PAYMENT');

CREATE INDEX IF NOT EXISTS outbox_events_sent_created_idx
    ON outbox_events (created_at)
    WHERE status = 'SENT';

CREATE TABLE IF NOT EXISTS ledger_audit_state (
    id INT PRIMARY KEY CHECK (id = 1),
    last_entry_id BIGINT NOT NULL DEFAULT 0,
    running_sum BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO ledger_audit_state (id, last_entry_id, running_sum)
VALUES (1, 0, 0)
ON CONFLICT (id) DO NOTHING;

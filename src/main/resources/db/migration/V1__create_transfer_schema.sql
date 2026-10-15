CREATE TABLE accounts (
    account_id VARCHAR(64) PRIMARY KEY,
    currency VARCHAR(3) NOT NULL CHECK (currency = 'USD'),
    balance NUMERIC(19,2) NOT NULL CHECK (balance >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT account_id_not_blank CHECK (btrim(account_id) <> '')
);

-- Acceptance records the request; execution later changes balances atomically.
CREATE TABLE transfers (
    transfer_id VARCHAR(64) PRIMARY KEY,
    source_account_id VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    destination_account_id VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(19,2) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL CHECK (currency = 'USD'),
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'COMPLETED', 'REJECTED')),
    rejection_reason VARCHAR(128),
    requested_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    CONSTRAINT transfer_id_not_blank CHECK (btrim(transfer_id) <> ''),
    CONSTRAINT distinct_accounts CHECK (source_account_id <> destination_account_id),
    CONSTRAINT transfer_outcome_consistent CHECK (
        (status = 'PENDING' AND completed_at IS NULL AND rejection_reason IS NULL)
        OR (status = 'COMPLETED' AND completed_at IS NOT NULL AND rejection_reason IS NULL)
        OR (status = 'REJECTED' AND completed_at IS NOT NULL AND rejection_reason IS NOT NULL)
    )
);

CREATE INDEX transfers_source_requested_idx
    ON transfers (source_account_id, requested_at);
CREATE INDEX transfers_destination_idx ON transfers (destination_account_id);

-- One TransferRequested event per accepted transfer. Publishing may repeat
-- after a crash; the event identity and consumer deduplication handle replay.
CREATE TABLE outbox_events (
    event_id UUID PRIMARY KEY,
    transfer_id VARCHAR(64) NOT NULL REFERENCES transfers(transfer_id),
    event_type VARCHAR(64) NOT NULL CHECK (event_type = 'TransferRequested'),
    event_version INTEGER NOT NULL CHECK (event_version = 1),
    topic VARCHAR(249) NOT NULL CHECK (topic = 'transfer-requests'),
    record_key VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at TIMESTAMPTZ,
    CONSTRAINT one_request_event_per_transfer UNIQUE (transfer_id, event_type),
    CONSTRAINT outbox_key_not_blank CHECK (btrim(record_key) <> '')
);

CREATE INDEX outbox_unpublished_idx ON outbox_events (created_at, event_id)
    WHERE published_at IS NULL;

-- Insert this marker in the same transaction as the balance changes and outcome.
-- Its scope is the logical consumer, so independent consumers can each process
-- the same transfer. Keep markers for as long as old events may be replayed.
CREATE TABLE processed_transfers (
    consumer_name VARCHAR(128) NOT NULL,
    transfer_id VARCHAR(64) NOT NULL REFERENCES transfers(transfer_id),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (consumer_name, transfer_id),
    CONSTRAINT consumer_name_not_blank CHECK (btrim(consumer_name) <> '')
);

CREATE INDEX processed_transfers_transfer_idx ON processed_transfers (transfer_id);

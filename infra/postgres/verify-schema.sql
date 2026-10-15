\set ON_ERROR_STOP on
BEGIN;
INSERT INTO accounts (account_id, currency, balance) VALUES
    ('schema-test-A', 'USD', 100), ('schema-test-B', 'USD', 0);

DO $$
BEGIN
    BEGIN
        INSERT INTO accounts (account_id, currency, balance)
            VALUES ('schema-test-negative', 'USD', -1);
        RAISE EXCEPTION 'Negative balance was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO transfers (transfer_id, source_account_id,
            destination_account_id, amount, currency, requested_at)
        VALUES ('schema-test-self', 'schema-test-A', 'schema-test-A',
            1, 'USD', CURRENT_TIMESTAMP);
        RAISE EXCEPTION 'Same-account transfer was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;

INSERT INTO transfers (transfer_id, source_account_id, destination_account_id,
    amount, currency, requested_at)
VALUES ('schema-test-transfer', 'schema-test-A', 'schema-test-B', 10, 'USD', CURRENT_TIMESTAMP);
INSERT INTO processed_transfers (consumer_name, transfer_id)
VALUES ('schema-test-consumer', 'schema-test-transfer');

DO $$
BEGIN
    BEGIN
        INSERT INTO processed_transfers (consumer_name, transfer_id)
        VALUES ('schema-test-consumer', 'schema-test-transfer');
        RAISE EXCEPTION 'Duplicate consumer processing marker was accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        UPDATE transfers SET status = 'COMPLETED'
        WHERE transfer_id = 'schema-test-transfer';
        RAISE EXCEPTION 'Completed transfer without completion time was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;
ROLLBACK;

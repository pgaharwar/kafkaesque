\set ON_ERROR_STOP on
-- Local practice data only. Re-running preserves existing balances.
INSERT INTO accounts (account_id, currency, balance) VALUES
    ('account-A', 'USD', 1000.00),
    ('account-B', 'USD', 500.00),
    ('account-C', 'USD', 0.00)
ON CONFLICT (account_id) DO NOTHING;

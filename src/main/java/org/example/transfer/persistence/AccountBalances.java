package org.example.transfer.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;

/** Called only inside the execution transaction after both accounts are locked. */
@Repository
public class AccountBalances {
    private final JdbcTemplate jdbc;

    public AccountBalances(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void debit(String accountId, BigDecimal amount) {
        requireOne(jdbc.update("UPDATE accounts SET balance = balance - ? WHERE account_id = ? AND balance >= ?",
                amount, accountId, amount));
    }

    public void credit(String accountId, BigDecimal amount) {
        requireOne(jdbc.update("UPDATE accounts SET balance = balance + ? WHERE account_id = ?", amount, accountId));
    }

    private void requireOne(int changed) {
        if (changed != 1) {
            throw new IllegalStateException("Expected to update exactly one locked account");
        }
    }
}

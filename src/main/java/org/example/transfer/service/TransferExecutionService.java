package org.example.transfer.service;

import org.example.transfer.exception.InvalidTransferEventException;
import org.example.transfer.model.TransferRequested;
import org.example.transfer.persistence.AccountBalances;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

@Service
public class TransferExecutionService {
    // This business deduplication namespace stays stable even if the Kafka group changes.
    public static final String CONSUMER_NAME = "transfer-executor-v1";
    private static final BigDecimal MAX_BALANCE = new BigDecimal("99999999999999999.99");
    private final JdbcTemplate jdbc;
    private final Validator validator;
    private final AccountBalances balances;

    public enum Outcome { COMPLETED, REJECTED, DUPLICATE }

    public TransferExecutionService(JdbcTemplate jdbc, Validator validator, AccountBalances balances) {
        this.jdbc = jdbc;
        this.validator = validator;
        this.balances = balances;
    }

    @Transactional(timeout = 10)
    public Outcome execute(String key, TransferRequested event) {
        var violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }
        if (!event.sourceAccountId().equals(key)) {
            throw new InvalidTransferEventException("Record key does not match source account");
        }

        // Serialize duplicate deliveries by stable business ID, across all instances.
        var requests = jdbc.query("SELECT * FROM transfers WHERE transfer_id = ? FOR UPDATE", (rs, row) ->
                new StoredTransfer(new TransferRequested(1, rs.getString("transfer_id"),
                        rs.getString("source_account_id"), rs.getString("destination_account_id"),
                        rs.getBigDecimal("amount"), rs.getString("currency"),
                        rs.getObject("requested_at", OffsetDateTime.class).toInstant()), rs.getString("status")),
                event.transferId());
        if (requests.isEmpty()) {
            throw new InvalidTransferEventException("Transfer has not been accepted in the system of record");
        }
        var stored = requests.getFirst();
        if (!matches(event, stored.event())) {
            throw new InvalidTransferEventException("Event differs from the accepted transfer");
        }
        boolean processed = Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM processed_transfers WHERE consumer_name = ? AND transfer_id = ?)
                """, Boolean.class, CONSUMER_NAME, event.transferId()));
        if (processed && !stored.status().equals("PENDING")) {
            return Outcome.DUPLICATE;
        }
        if (processed || !stored.status().equals("PENDING")) {
            throw new IllegalStateException("Transfer outcome and processing marker are inconsistent");
        }

        // Deterministic ordering also protects opposite-direction transfers from deadlock.
        var accounts = jdbc.query("""
                SELECT account_id, currency, balance FROM accounts
                WHERE account_id IN (?, ?) ORDER BY account_id FOR UPDATE
                """, (rs, row) -> new Account(rs.getString("account_id"), rs.getString("currency"),
                rs.getBigDecimal("balance")), event.sourceAccountId(), event.destinationAccountId());
        if (accounts.size() != 2 || accounts.stream().anyMatch(a -> !a.currency().equals(event.currency()))) {
            throw new IllegalStateException("Accepted transfer accounts are missing or have incompatible currency");
        }
        var source = accounts.stream().filter(a -> a.id().equals(event.sourceAccountId())).findFirst().orElseThrow();
        var destination = accounts.stream().filter(a -> a.id().equals(event.destinationAccountId())).findFirst().orElseThrow();
        if (source.balance().compareTo(event.amount()) < 0) {
            return reject(event, "INSUFFICIENT_FUNDS");
        }
        if (destination.balance().add(event.amount()).compareTo(MAX_BALANCE) > 0) {
            return reject(event, "DESTINATION_BALANCE_LIMIT");
        }

        balances.debit(source.id(), event.amount());
        balances.credit(destination.id(), event.amount());
        jdbc.update("""
                UPDATE transfers SET status = 'COMPLETED', completed_at = clock_timestamp()
                WHERE transfer_id = ?
                """, event.transferId());
        markProcessed(event.transferId());
        return Outcome.COMPLETED;
    }

    private Outcome reject(TransferRequested event, String reason) {
        jdbc.update("""
                UPDATE transfers SET status = 'REJECTED', rejection_reason = ?, completed_at = clock_timestamp()
                WHERE transfer_id = ?
                """, reason, event.transferId());
        markProcessed(event.transferId());
        return Outcome.REJECTED;
    }

    private void markProcessed(String transferId) {
        jdbc.update("INSERT INTO processed_transfers (consumer_name, transfer_id) VALUES (?, ?)",
                CONSUMER_NAME, transferId);
    }

    private boolean matches(TransferRequested incoming, TransferRequested stored) {
        return incoming.sourceAccountId().equals(stored.sourceAccountId())
                && incoming.destinationAccountId().equals(stored.destinationAccountId())
                && incoming.amount().compareTo(stored.amount()) == 0
                && incoming.currency().equals(stored.currency())
                && incoming.requestedAt().equals(stored.requestedAt());
    }

    private record StoredTransfer(TransferRequested event, String status) { }
    private record Account(String id, String currency, BigDecimal balance) { }
}

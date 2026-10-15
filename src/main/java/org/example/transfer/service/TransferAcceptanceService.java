package org.example.transfer.service;

import org.example.transfer.exception.TransferAcceptanceException;
import org.example.transfer.model.CreateTransferRequest;
import org.example.transfer.model.TransferAcceptance;
import org.example.transfer.model.TransferRequested;
import org.example.transfer.persistence.TransferOutbox;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

import static org.example.transfer.exception.TransferAcceptanceException.Reason.ACCOUNT_NOT_FOUND;
import static org.example.transfer.exception.TransferAcceptanceException.Reason.CONFLICT;

@Service
public class TransferAcceptanceService {
    private final JdbcTemplate jdbc;
    private final Validator validator;
    private final TransferOutbox outbox;

    public TransferAcceptanceService(JdbcTemplate jdbc, Validator validator, TransferOutbox outbox) {
        this.jdbc = jdbc;
        this.validator = validator;
        this.outbox = outbox;
    }

    @Transactional
    public TransferAcceptance accept(CreateTransferRequest request) {
        var event = new TransferRequested(1, request.transferId(), request.sourceAccountId(),
                request.destinationAccountId(), request.amount(), request.currency(),
                Instant.now().truncatedTo(ChronoUnit.MICROS));
        var violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        var existing = find(request.transferId());
        if (existing.isPresent()) {
            return replay(request, existing.get());
        }

        // Hold shared locks until commit, preventing account removal during acceptance.
        var accounts = jdbc.queryForList("""
                SELECT account_id FROM accounts WHERE account_id IN (?, ?)
                ORDER BY account_id FOR KEY SHARE
                """, String.class, request.sourceAccountId(), request.destinationAccountId());
        if (accounts.size() != 2) {
            throw new TransferAcceptanceException(ACCOUNT_NOT_FOUND,
                    "Source or destination account does not exist");
        }

        // A unique ID arbitrates concurrent submissions. PostgreSQL waits for a
        // conflicting transaction, then returns 0 if that request committed.
        int inserted = jdbc.update("""
                INSERT INTO transfers (transfer_id, source_account_id, destination_account_id,
                    amount, currency, requested_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (transfer_id) DO NOTHING
                """, event.transferId(), event.sourceAccountId(), event.destinationAccountId(),
                event.amount(), event.currency(), OffsetDateTime.ofInstant(event.requestedAt(), java.time.ZoneOffset.UTC));
        if (inserted == 0) {
            return replay(request, find(request.transferId()).orElseThrow());
        }

        // Uses the same transaction as the request insert. Any failure rolls both back.
        outbox.append(event);
        return new TransferAcceptance(event.transferId(), "PENDING", event.requestedAt(), true);
    }

    private Optional<StoredTransfer> find(String id) {
        return jdbc.query("""
                SELECT transfer_id, source_account_id, destination_account_id, amount,
                    currency, status, requested_at FROM transfers WHERE transfer_id = ?
                """, (rs, row) -> new StoredTransfer(
                new CreateTransferRequest(rs.getString("transfer_id"), rs.getString("source_account_id"),
                        rs.getString("destination_account_id"), rs.getBigDecimal("amount"), rs.getString("currency")),
                rs.getString("status"), rs.getObject("requested_at", OffsetDateTime.class).toInstant()), id)
                .stream().findFirst();
    }

    private TransferAcceptance replay(CreateTransferRequest request, StoredTransfer stored) {
        var original = stored.request();
        if (!request.sourceAccountId().equals(original.sourceAccountId())
                || !request.destinationAccountId().equals(original.destinationAccountId())
                || request.amount().compareTo(original.amount()) != 0
                || !request.currency().equals(original.currency())) {
            throw new TransferAcceptanceException(CONFLICT,
                    "Transfer ID is already associated with a different request");
        }
        return new TransferAcceptance(request.transferId(), stored.status(), stored.requestedAt(), false);
    }

    private record StoredTransfer(CreateTransferRequest request, String status, Instant requestedAt) {
    }
}

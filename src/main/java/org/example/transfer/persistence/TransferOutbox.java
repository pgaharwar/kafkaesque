package org.example.transfer.persistence;

import org.example.transfer.model.TransferRequested;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;
import java.util.Optional;

@Repository
public class TransferOutbox {
    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    public TransferOutbox(JdbcTemplate jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void append(TransferRequested event) {
        // Explicit wire fields prevent helper methods becoming JSON properties.
        var payload = json.createObjectNode()
                .put("eventVersion", event.eventVersion())
                .put("transferId", event.transferId())
                .put("sourceAccountId", event.sourceAccountId())
                .put("destinationAccountId", event.destinationAccountId())
                .put("amount", event.amount().toPlainString())
                .put("currency", event.currency())
                .put("requestedAt", event.requestedAt().toString());
        jdbc.update("""
                INSERT INTO outbox_events
                    (event_id, transfer_id, event_type, event_version, topic, record_key, payload)
                VALUES (?, ?, 'TransferRequested', 1, 'transfer-requests', ?, CAST(? AS jsonb))
                """, UUID.randomUUID(), event.transferId(), event.sourceAccountId(),
                json.writeValueAsString(payload));
    }

    public Optional<PendingEvent> nextUnpublished() {
        return jdbc.query("""
                SELECT event_id, topic, record_key, payload::text AS payload
                FROM outbox_events WHERE published_at IS NULL
                ORDER BY created_at, event_id LIMIT 1 FOR UPDATE
                """, (rs, row) -> new PendingEvent(rs.getObject("event_id", UUID.class),
                rs.getString("topic"), rs.getString("record_key"), rs.getString("payload")))
                .stream().findFirst();
    }

    public void markPublished(UUID eventId) {
        int updated = jdbc.update("""
                UPDATE outbox_events SET published_at = clock_timestamp()
                WHERE event_id = ? AND published_at IS NULL
                """, eventId);
        if (updated != 1) {
            throw new IllegalStateException("Outbox publication marker was not updated");
        }
    }

    public record PendingEvent(UUID eventId, String topic, String key, String payload) {
    }
}

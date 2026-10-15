package org.example.transfer;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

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
}

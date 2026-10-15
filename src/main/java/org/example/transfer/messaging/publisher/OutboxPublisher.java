package org.example.transfer.messaging.publisher;

import org.example.transfer.persistence.TransferOutbox;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxPublisher {
    // All application instances use the same transaction-scoped dispatcher lock.
    static final long DISPATCHER_LOCK_ID = 510032231L;

    private final JdbcTemplate jdbc;
    private final TransferOutbox outbox;
    private final KafkaOutboxSender sender;

    public OutboxPublisher(JdbcTemplate jdbc, TransferOutbox outbox, KafkaOutboxSender sender) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.sender = sender;
    }

    @Transactional(timeout = 30)
    public boolean publishNext() {
        // One active dispatcher avoids concurrent workers overtaking a failed row.
        if (!Boolean.TRUE.equals(jdbc.queryForObject("SELECT pg_try_advisory_xact_lock(?)",
                Boolean.class, DISPATCHER_LOCK_ID))) {
            return false;
        }
        var pending = outbox.nextUnpublished();
        if (pending.isEmpty()) {
            return false;
        }
        var event = pending.get();
        sender.send(event);
        outbox.markPublished(event.eventId());
        return true;
    }
}

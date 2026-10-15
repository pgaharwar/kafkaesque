package org.example.transfer.messaging.publisher;

import org.example.transfer.persistence.TransferOutbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class KafkaOutboxSender {
    private final KafkaTemplate<String, String> kafka;
    private final Duration ackTimeout;

    public KafkaOutboxSender(KafkaTemplate<String, String> kafka,
                            @Value("${app.outbox.ack-timeout:15s}") Duration ackTimeout) {
        this.kafka = kafka;
        this.ackTimeout = ackTimeout;
        if (ackTimeout.isNegative() || ackTimeout.isZero() || ackTimeout.compareTo(Duration.ofSeconds(20)) > 0) {
            throw new IllegalArgumentException("Outbox acknowledgment timeout must be positive and at most 20 seconds");
        }
    }

    public void send(TransferOutbox.PendingEvent event) {
        var record = new ProducerRecord<>(event.topic(), event.key(), event.payload());
        record.headers().add("outbox-event-id", event.eventId().toString().getBytes(StandardCharsets.UTF_8));
        try {
            kafka.send(record).get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while awaiting Kafka acknowledgment", exception);
        } catch (ExecutionException | TimeoutException exception) {
            // The outcome may be unknown. Keep the outbox row pending for replay.
            throw new IllegalStateException("Kafka publication was not confirmed", exception);
        }
    }
}

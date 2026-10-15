package org.example.transfer.messaging.publisher;

import org.example.transfer.persistence.TransferOutbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaOutboxSenderTest {
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final TransferOutbox.PendingEvent event = new TransferOutbox.PendingEvent(
            UUID.randomUUID(), "transfer-requests", "account-A", "{}");

    @Test
    void timeoutReportsUnconfirmedOutcome() {
        when(kafka.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(new CompletableFuture<SendResult<String, String>>());
        var sender = new KafkaOutboxSender(kafka, Duration.ofMillis(1));
        assertThatThrownBy(() -> sender.send(event)).isInstanceOf(IllegalStateException.class)
                .hasMessage("Kafka publication was not confirmed");
    }

    @Test
    void interruptionPreservesThreadInterruptFlag() {
        when(kafka.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(new CompletableFuture<SendResult<String, String>>());
        var sender = new KafkaOutboxSender(kafka, Duration.ofSeconds(1));
        try {
            Thread.currentThread().interrupt();
            assertThatThrownBy(() -> sender.send(event)).isInstanceOf(IllegalStateException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}

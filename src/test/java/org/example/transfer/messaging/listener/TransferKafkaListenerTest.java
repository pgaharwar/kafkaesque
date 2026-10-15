package org.example.transfer.messaging.listener;

import org.example.transfer.exception.InvalidTransferEventException;
import org.example.transfer.model.TransferRequested;
import org.example.transfer.service.TransferExecutionService;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class TransferKafkaListenerTest {
    private final TransferEventDecoder decoder = mock(TransferEventDecoder.class);
    private final TransferExecutionService execution = mock(TransferExecutionService.class);
    private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final TransferKafkaListener listener = new TransferKafkaListener(decoder, execution, metrics);
    private final ConsumerRecord<String, String> record = new ConsumerRecord<>("transfer-requests", 0, 1, "A", "payload");
    private final TransferRequested event = new TransferRequested(1, "T1", "A", "B", new BigDecimal("1.00"), "USD", Instant.now());

    @AfterEach
    void closeMetrics() { metrics.close(); }

    @Test
    void acknowledgesOnlyAfterTransactionalServiceReturns() {
        when(decoder.decode("payload")).thenReturn(event);
        when(execution.execute("A", event)).thenReturn(TransferExecutionService.Outcome.COMPLETED);
        listener.onRecord(record, acknowledgment);
        var order = inOrder(execution, acknowledgment);
        order.verify(execution).execute("A", event);
        order.verify(acknowledgment).acknowledge();
    }

    @Test
    void executionFailureDoesNotAcknowledge() {
        when(decoder.decode("payload")).thenReturn(event);
        when(execution.execute("A", event)).thenThrow(new IllegalStateException("injected DB failure"));
        assertThatThrownBy(() -> listener.onRecord(record, acknowledgment)).isInstanceOf(IllegalStateException.class);
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void malformedPayloadDoesNotExecuteOrAcknowledge() {
        when(decoder.decode("payload")).thenThrow(new InvalidTransferEventException("bad payload"));
        assertThatThrownBy(() -> listener.onRecord(record, acknowledgment)).isInstanceOf(InvalidTransferEventException.class);
        verifyNoInteractions(execution, acknowledgment);
    }
}

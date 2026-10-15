package org.example.transfer.messaging.listener;

import org.example.transfer.service.TransferExecutionService;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.consumer.enabled", havingValue = "true")
public class TransferKafkaListener {
    public static final String LISTENER_ID = "transfer-executor";
    private final TransferEventDecoder decoder;
    private final TransferExecutionService execution;
    private final MeterRegistry metrics;

    public TransferKafkaListener(TransferEventDecoder decoder, TransferExecutionService execution, MeterRegistry metrics) {
        this.decoder = decoder;
        this.execution = execution;
        this.metrics = metrics;
    }

    @KafkaListener(id = LISTENER_ID, topics = "transfer-requests", idIsGroup = false)
    public void onRecord(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        var event = decoder.decode(record.value());
        // Calls a separate transactional bean: commit completes before execute returns.
        var outcome = execution.execute(record.key(), event);
        acknowledgment.acknowledge();
        metrics.counter("transfer.deliveries", "outcome", outcome.name()).increment();
    }
}

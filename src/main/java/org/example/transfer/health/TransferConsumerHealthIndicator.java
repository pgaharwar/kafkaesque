package org.example.transfer.health;

import org.example.transfer.messaging.listener.TransferKafkaListener;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

@Component("transferConsumer")
public class TransferConsumerHealthIndicator implements HealthIndicator {
    private final boolean enabled;
    private final ObjectProvider<KafkaListenerEndpointRegistry> registry;

    public TransferConsumerHealthIndicator(@Value("${app.consumer.enabled:false}") boolean enabled,
                                           ObjectProvider<KafkaListenerEndpointRegistry> registry) {
        this.enabled = enabled;
        this.registry = registry;
    }

    @Override
    public Health health() {
        if (!enabled) {
            return Health.up().withDetail("enabled", false).build();
        }
        var endpointRegistry = registry.getIfAvailable();
        var container = endpointRegistry == null ? null
                : endpointRegistry.getListenerContainer(TransferKafkaListener.LISTENER_ID);
        return container != null && container.isRunning() && container.isInExpectedState()
                ? Health.up().build() : Health.down().withDetail("reason", "Transfer listener is not running normally").build();
    }
}

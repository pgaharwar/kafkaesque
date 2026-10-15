package org.example.transfer.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.CommonErrorHandler;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.consumer.enabled", havingValue = "true")
public class TransferConsumerConfiguration {
    @Bean
    CommonErrorHandler transferConsumerErrorHandler() {
        // Until retry/DLQ recovery is implemented, stop without skipping bad records.
        return new CommonContainerStoppingErrorHandler();
    }
}

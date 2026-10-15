package org.example.transfer.messaging.publisher;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Duration;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "app.outbox.enabled", havingValue = "true")
public class OutboxScheduling {
    private static final Logger LOG = LoggerFactory.getLogger(OutboxScheduling.class);
    private final OutboxPublisher publisher;
    private final Counter published;
    private final Counter failed;
    private final Duration retryBackoff;
    private long retryAfterNanos;

    public OutboxScheduling(OutboxPublisher publisher, MeterRegistry registry,
                            @Value("${app.outbox.retry-backoff:30s}") Duration retryBackoff) {
        this.publisher = publisher;
        this.published = registry.counter("outbox.publications", "result", "published");
        this.failed = registry.counter("outbox.publications", "result", "failed");
        this.retryBackoff = retryBackoff;
        if (retryBackoff.isNegative() || retryBackoff.isZero()) {
            throw new IllegalArgumentException("Outbox retry backoff must be positive");
        }
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay:1s}")
    public void poll() {
        if (retryAfterNanos != 0 && System.nanoTime() - retryAfterNanos < 0) {
            return;
        }
        try {
            if (publisher.publishNext()) {
                // The transaction proxy has committed before we count success.
                published.increment();
            }
            retryAfterNanos = 0;
        } catch (RuntimeException exception) {
            failed.increment();
            retryAfterNanos = System.nanoTime() + retryBackoff.toNanos();
            LOG.warn("Outbox publication failed; pending events retained, retrying after {}", retryBackoff, exception);
        }
    }
}

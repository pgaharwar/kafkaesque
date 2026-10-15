package org.example.transfer.messaging.publisher;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxSchedulingTest {
    @Test
    void failurePausesPollingAndCountsFailedAttempt() {
        var publisher = mock(OutboxPublisher.class);
        when(publisher.publishNext()).thenThrow(new IllegalStateException("injected publication failure"));
        var metrics = new SimpleMeterRegistry();
        try {
            var scheduling = new OutboxScheduling(publisher, metrics, Duration.ofHours(1));
            scheduling.poll();
            scheduling.poll();
            verify(publisher, times(1)).publishNext();
            assertThat(metrics.get("outbox.publications").tag("result", "failed").counter().count()).isEqualTo(1);
            assertThat(metrics.get("outbox.publications").tag("result", "published").counter().count()).isZero();
        } finally {
            metrics.close();
        }
    }

    @Test
    void countsCommittedPublicationsButNotEmptyPolls() {
        var publisher = mock(OutboxPublisher.class);
        when(publisher.publishNext()).thenReturn(true, false);
        var metrics = new SimpleMeterRegistry();
        try {
            var scheduling = new OutboxScheduling(publisher, metrics, Duration.ofSeconds(30));
            scheduling.poll();
            scheduling.poll();
            assertThat(metrics.get("outbox.publications").tag("result", "published").counter().count()).isEqualTo(1);
        } finally {
            metrics.close();
        }
    }
}

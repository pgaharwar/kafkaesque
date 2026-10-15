package org.example.transfer.messaging.publisher;

import org.example.transfer.model.CreateTransferRequest;
import org.example.transfer.persistence.TransferOutbox;
import org.example.transfer.service.TransferAcceptanceService;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"app.outbox.enabled=false", "app.consumer.enabled=false"})
@ActiveProfiles("local")
@Testcontainers
class OutboxPublisherIT {
    @Container
    static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:17.6");
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.1");

    @DynamicPropertySource
    static void connectionProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @BeforeAll
    static void createTopic() throws Exception {
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            // This isolated test broker checks application behavior, not replica failover.
            admin.createTopics(List.of(new NewTopic("transfer-requests", 3, (short) 1)))
                    .all().get(20, TimeUnit.SECONDS);
        }
    }

    @Autowired private OutboxPublisher publisher;
    @Autowired private TransferAcceptanceService acceptance;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private PlatformTransactionManager transactions;
    @MockitoSpyBean private KafkaOutboxSender sender;
    @MockitoSpyBean private TransferOutbox outbox;

    private final String prefix = "publish-it-" + UUID.randomUUID();
    private final String source = prefix + "-A";
    private final String destination = prefix + "-B";

    @BeforeEach
    void createAccounts() {
        jdbc.update("INSERT INTO accounts (account_id, currency, balance) VALUES (?, 'USD', 100), (?, 'USD', 0)",
                source, destination);
    }

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM outbox_events WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM transfers WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM accounts WHERE account_id LIKE ?", prefix + "%");
    }

    @Test
    void publishesStoredPayloadsInDispatchOrderWithStableKeyAndEventIdentity() {
        accept("T1");
        accept("T2");
        var stored = jdbc.queryForList("SELECT payload::text FROM outbox_events ORDER BY created_at, event_id", String.class);
        try (var consumer = consumerAtEnd()) {
            assertThat(publisher.publishNext()).isTrue();
            assertThat(publisher.publishNext()).isTrue();
            assertThat(publisher.publishNext()).isFalse();
            var records = read(consumer, 2);
            assertThat(records).extracting(ConsumerRecord::value).containsExactlyElementsOf(stored);
            assertThat(records).extracting(ConsumerRecord::key).containsOnly(source);
            assertThat(records.get(0).partition()).isEqualTo(records.get(1).partition());
            assertThat(records.get(1).offset()).isEqualTo(records.get(0).offset() + 1);
            for (var record : records) {
                assertThat(eventId(record)).isNotBlank();
            }
        }
        assertThat(unpublished()).isZero();
    }

    @Test
    void sendFailureKeepsRowPendingForAnotherAttempt() {
        accept("T1");
        doThrow(new IllegalStateException("injected Kafka failure")).when(sender).send(any());
        assertThatThrownBy(() -> publisher.publishNext()).isInstanceOf(IllegalStateException.class);
        assertThat(unpublished()).isEqualTo(1);
        doCallRealMethod().when(sender).send(any());
        assertThat(publisher.publishNext()).isTrue();
        assertThat(unpublished()).isZero();
    }

    @Test
    void databaseFailureAfterKafkaAckCausesReplayOfSameBusinessEvent() {
        accept("T1");
        try (var consumer = consumerAtEnd()) {
            doThrow(new IllegalStateException("injected marker failure")).when(outbox).markPublished(any());
            assertThatThrownBy(() -> publisher.publishNext()).isInstanceOf(IllegalStateException.class);
            assertThat(unpublished()).isEqualTo(1);
            var first = read(consumer, 1).getFirst();

            doCallRealMethod().when(outbox).markPublished(any());
            assertThat(publisher.publishNext()).isTrue();
            var replay = read(consumer, 1).getFirst();
            assertThat(replay.value()).isEqualTo(first.value());
            assertThat(eventId(replay)).isEqualTo(eventId(first));
            assertThat(replay.partition()).isEqualTo(first.partition());
            assertThat(replay.offset()).isGreaterThan(first.offset());
        }
        assertThat(unpublished()).isZero();
    }

    @Test
    void competingDispatcherDoesNotPublishWhileLockIsHeld() {
        accept("T1");
        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            jdbc.execute("SELECT pg_advisory_xact_lock(" + OutboxPublisher.DISPATCHER_LOCK_ID + ")");
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                assertThat(executor.submit(() -> publisher.publishNext()).get(10, TimeUnit.SECONDS)).isFalse();
            } catch (Exception exception) {
                throw new AssertionError(exception);
            }
        });
        assertThat(unpublished()).isEqualTo(1);
        assertThat(publisher.publishNext()).isTrue();
        assertThat(unpublished()).isZero();
    }

    private void accept(String suffix) {
        acceptance.accept(new CreateTransferRequest(prefix + "-" + suffix, source, destination,
                new BigDecimal("10.00"), "USD"));
    }

    private long unpublished() {
        return jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Long.class);
    }

    private KafkaConsumer<String, String> consumerAtEnd() {
        var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(),
                "key.deserializer", StringDeserializer.class,
                "value.deserializer", StringDeserializer.class,
                "enable.auto.commit", false,
                "allow.auto.create.topics", false));
        var partitions = IntStream.range(0, 3).mapToObj(i -> new TopicPartition("transfer-requests", i)).toList();
        consumer.assign(partitions);
        consumer.seekToEnd(partitions);
        partitions.forEach(consumer::position);
        return consumer;
    }

    private List<ConsumerRecord<String, String>> read(KafkaConsumer<String, String> consumer, int expected) {
        var records = new ArrayList<ConsumerRecord<String, String>>();
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (records.size() < expected && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(250)).forEach(records::add);
        }
        assertThat(records).hasSize(expected);
        return records;
    }

    private String eventId(ConsumerRecord<String, String> record) {
        return new String(record.headers().lastHeader("outbox-event-id").value(), StandardCharsets.UTF_8);
    }
}

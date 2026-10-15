package org.example.transfer.messaging.listener;

import org.example.transfer.messaging.publisher.OutboxPublisher;
import org.example.transfer.model.CreateTransferRequest;
import org.example.transfer.service.TransferAcceptanceService;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"app.outbox.enabled=false", "app.consumer.enabled=true"})
@ActiveProfiles("local")
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TransferConsumerIT {
    @Container
    static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:17.6");
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.1");
    private static final String GROUP = "consumer-it-" + UUID.randomUUID();

    @DynamicPropertySource
    static void connections(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP);
    }

    @BeforeAll
    static void createTopic() throws Exception {
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic("transfer-requests", 3, (short) 1)))
                    .all().get(20, TimeUnit.SECONDS);
        }
    }

    @Autowired private TransferAcceptanceService acceptance;
    @Autowired private OutboxPublisher publisher;
    @Autowired private KafkaTemplate<String, String> kafka;
    @Autowired private JdbcTemplate jdbc;
    @LocalServerPort private int port;

    private final String prefix = "consume-it-" + UUID.randomUUID();
    private final String source = prefix + "-A";
    private final String destination = prefix + "-B";
    private final String transfer = prefix + "-T";

    @BeforeEach
    void setup() {
        jdbc.update("INSERT INTO accounts (account_id, currency, balance) VALUES (?, 'USD', 100), (?, 'USD', 0)", source, destination);
    }

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM processed_transfers WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM outbox_events WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM transfers WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM accounts WHERE account_id LIKE ?", prefix + "%");
    }

    @Test
    @Order(1)
    void completesPublishedTransferAndAcknowledgesDuplicateWithoutRepeatingDebit() throws Exception {
        acceptAndPublish("25.00");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(status()).isEqualTo("COMPLETED"));
        var payload = jdbc.queryForObject("SELECT payload::text FROM outbox_events WHERE transfer_id = ?", String.class, transfer);
        var replay = kafka.send("transfer-requests", source, payload).get(15, TimeUnit.SECONDS).getRecordMetadata();
        awaitCommitted(new TopicPartition(replay.topic(), replay.partition()), replay.offset() + 1);
        assertBalances("75.00", "25.00");
        assertThat(markerCount()).isEqualTo(1);
        assertThat(readiness()).isEqualTo(200);
    }

    @Test
    @Order(2)
    void businessRejectionIsRecordedAndAcknowledged() throws Exception {
        acceptAndPublish("150.00");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(status()).isEqualTo("REJECTED"));
        var payload = jdbc.queryForObject("SELECT payload::text FROM outbox_events WHERE transfer_id = ?", String.class, transfer);
        var replay = kafka.send("transfer-requests", source, payload).get(15, TimeUnit.SECONDS).getRecordMetadata();
        awaitCommitted(new TopicPartition(replay.topic(), replay.partition()), replay.offset() + 1);
        assertBalances("100.00", "0.00");
        assertThat(markerCount()).isEqualTo(1);
        assertThat(readiness()).isEqualTo(200);
    }

    @Test
    @Order(3)
    void malformedEventStopsConsumerFailsReadinessAndDoesNotCommitPastBadRecord() throws Exception {
        var bad = kafka.send("transfer-requests", source, "{not-json")
                .get(15, TimeUnit.SECONDS).getRecordMetadata();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(readiness()).isEqualTo(503));
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            var committed = offsets.get(new TopicPartition(bad.topic(), bad.partition()));
            assertThat(committed == null || committed.offset() <= bad.offset()).isTrue();
        }
        assertThat(markerCount()).isZero();
        assertBalances("100.00", "0.00");
    }

    private void acceptAndPublish(String amount) {
        acceptance.accept(new CreateTransferRequest(transfer, source, destination, new BigDecimal(amount), "USD"));
        assertThat(publisher.publishNext()).isTrue();
    }

    private void awaitCommitted(TopicPartition partition, long nextOffset) {
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
                assertThat(offsets.get(partition)).isNotNull();
                assertThat(offsets.get(partition).offset()).isGreaterThanOrEqualTo(nextOffset);
            });
        }
    }

    private int readiness() throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/actuator/health/readiness"))
                    .GET().build(), HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }

    private String status() {
        return jdbc.queryForObject("SELECT status FROM transfers WHERE transfer_id = ?", String.class, transfer);
    }

    private long markerCount() {
        return jdbc.queryForObject("SELECT count(*) FROM processed_transfers WHERE transfer_id = ?", Long.class, transfer);
    }

    private void assertBalances(String from, String to) {
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE account_id = ?", BigDecimal.class, source))
                .isEqualByComparingTo(from);
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE account_id = ?", BigDecimal.class, destination))
                .isEqualByComparingTo(to);
    }
}

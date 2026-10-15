package org.example.transfer.service;

import org.example.transfer.exception.TransferAcceptanceException;
import org.example.transfer.model.CreateTransferRequest;
import org.example.transfer.persistence.TransferOutbox;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

/** Opt-in tests against disposable PostgreSQL, independent of the running lab. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"app.outbox.enabled=false", "app.consumer.enabled=false"})
@ActiveProfiles("local")
@Testcontainers
class TransferAcceptanceIT {
    @Container
    static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:17.6");

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
    }

    @Autowired private TransferAcceptanceService service;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private JsonMapper json;
    @MockitoSpyBean private TransferOutbox outbox;
    @LocalServerPort private int port;

    private final String prefix = "it-" + UUID.randomUUID();
    private final String source = prefix + "-A";
    private final String destination = prefix + "-B";
    private final String transfer = prefix + "-T";

    @BeforeEach
    void createAccounts() {
        jdbc.update("INSERT INTO accounts (account_id, currency, balance) VALUES (?, 'USD', 100), (?, 'USD', 0)",
                source, destination);
    }

    @AfterEach
    void removeTestRows() {
        jdbc.update("DELETE FROM outbox_events WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM transfers WHERE transfer_id LIKE ?", prefix + "%");
        jdbc.update("DELETE FROM accounts WHERE account_id LIKE ?", prefix + "%");
    }

    @Test
    void storesRequestAndVersionedOutboxWithoutChangingBalances() {
        var accepted = service.accept(request("25.00"));
        assertThat(accepted.created()).isTrue();
        assertThat(accepted.status()).isEqualTo("PENDING");
        var row = jdbc.queryForMap("SELECT record_key, payload::text AS payload, published_at FROM outbox_events WHERE transfer_id = ?", transfer);
        assertThat(row.get("record_key")).isEqualTo(source);
        assertThat(row.get("published_at")).isNull();
        var payload = json.readTree((String) row.get("payload"));
        assertThat(payload.get("eventVersion").intValue()).isEqualTo(1);
        assertThat(payload.get("amount").isString()).isTrue();
        assertThat(payload.get("amount").asString()).isEqualTo("25.00");
        assertThat(payload.get("requestedAt").asString()).isEqualTo(accepted.requestedAt().toString());
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE account_id = ?", BigDecimal.class, source))
                .isEqualByComparingTo("100.00");
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE account_id = ?", BigDecimal.class, destination))
                .isEqualByComparingTo("0.00");
    }

    @Test
    void retryReturnsOriginalAcceptanceAndConflictingReuseIsRejected() {
        var first = service.accept(request("25.00"));
        var repeated = service.accept(request("25.0"));
        assertThat(repeated.created()).isFalse();
        assertThat(repeated.requestedAt()).isEqualTo(first.requestedAt());
        assertThatThrownBy(() -> service.accept(request("26.00")))
                .isInstanceOf(TransferAcceptanceException.class);
        assertThat(count("transfers")).isEqualTo(1);
        assertThat(count("outbox_events")).isEqualTo(1);
    }

    @Test
    void outboxFailureRollsBackAcceptedRequest() {
        doThrow(new IllegalStateException("injected outbox failure")).when(outbox).append(any());
        assertThatThrownBy(() -> service.accept(request("25.00")))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count("transfers")).isZero();
        assertThat(count("outbox_events")).isZero();
    }

    @Test
    void simultaneousDuplicateRequestsCreateExactlyOneRequestAndOutboxRow() throws Exception {
        var start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> { start.await(); return service.accept(request("25.00")); });
            var second = executor.submit(() -> { start.await(); return service.accept(request("25.00")); });
            start.countDown();
            var a = first.get(10, TimeUnit.SECONDS);
            var b = second.get(10, TimeUnit.SECONDS);
            assertThat(a.created()).isNotEqualTo(b.created());
            assertThat(a.requestedAt()).isEqualTo(b.requestedAt());
        }
        assertThat(count("transfers")).isEqualTo(1);
        assertThat(count("outbox_events")).isEqualTo(1);
    }

    @Test
    void httpReportsAcceptanceReplayConflictValidationAndMissingAccounts() throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            assertThat(post(client, request("25.00")).statusCode()).isEqualTo(202);
            assertThat(post(client, request("25.00")).statusCode()).isEqualTo(200);
            assertThat(post(client, request("26.00")).statusCode()).isEqualTo(409);
            assertThat(post(client, request("0.00")).statusCode()).isEqualTo(400);
            var missing = new CreateTransferRequest(prefix + "-missing", source, prefix + "-absent",
                    new BigDecimal("1.00"), "USD");
            assertThat(post(client, missing).statusCode()).isEqualTo(404);
        }
        assertThat(count("transfers")).isEqualTo(1);
        assertThat(count("outbox_events")).isEqualTo(1);
    }

    private HttpResponse<String> post(HttpClient client, CreateTransferRequest request) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/transfers"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(request)))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private CreateTransferRequest request(String amount) {
        return new CreateTransferRequest(transfer, source, destination, new BigDecimal(amount), "USD");
    }

    private long count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table + " WHERE transfer_id LIKE ?", Long.class, prefix + "%");
    }
}

package org.example.transfer.service;

import org.example.transfer.exception.InvalidTransferEventException;
import org.example.transfer.model.CreateTransferRequest;
import org.example.transfer.model.TransferRequested;
import org.example.transfer.persistence.AccountBalances;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"app.outbox.enabled=false", "app.consumer.enabled=false"})
@ActiveProfiles("local")
@Testcontainers
class TransferExecutionIT {
    @Container
    static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:17.6");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
    }

    @Autowired private TransferAcceptanceService acceptance;
    @Autowired private TransferExecutionService execution;
    @Autowired private JdbcTemplate jdbc;
    @MockitoSpyBean private AccountBalances balances;

    private final String prefix = "execute-it-" + UUID.randomUUID();
    private final String source = prefix + "-A";
    private final String destination = prefix + "-B";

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
    void completesOnceAndTreatsReplayAsDuplicate() {
        var event = accept("T1", source, destination, "25.00");
        assertThat(execution.execute(source, event)).isEqualTo(TransferExecutionService.Outcome.COMPLETED);
        assertThat(execution.execute(source, event)).isEqualTo(TransferExecutionService.Outcome.DUPLICATE);
        assertBalances("75.00", "25.00");
        assertThat(status(event)).isEqualTo("COMPLETED");
        assertThat(markerCount()).isEqualTo(1);
    }

    @Test
    void insufficientFundsIsFinalRejectionWithNoBalanceChanges() {
        var event = accept("T1", source, destination, "150.00");
        assertThat(execution.execute(source, event)).isEqualTo(TransferExecutionService.Outcome.REJECTED);
        assertThat(reason(event)).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(execution.execute(source, event)).isEqualTo(TransferExecutionService.Outcome.DUPLICATE);
        assertBalances("100.00", "0.00");
        assertThat(markerCount()).isEqualTo(1);
    }

    @Test
    void creditFailureRollsBackDebitOutcomeAndMarker() {
        var event = accept("T1", source, destination, "25.00");
        doThrow(new IllegalStateException("injected credit failure")).when(balances).credit(anyString(), any());
        assertThatThrownBy(() -> execution.execute(source, event)).isInstanceOf(IllegalStateException.class);
        assertBalances("100.00", "0.00");
        assertThat(status(event)).isEqualTo("PENDING");
        assertThat(markerCount()).isZero();
        doCallRealMethod().when(balances).credit(anyString(), any());
        assertThat(execution.execute(source, event)).isEqualTo(TransferExecutionService.Outcome.COMPLETED);
        assertBalances("75.00", "25.00");
    }

    @Test
    void simultaneousDuplicateDeliveriesMoveFundsOnlyOnce() throws Exception {
        var event = accept("T1", source, destination, "25.00");
        assertThat(concurrently(event, event)).containsExactlyInAnyOrder(
                TransferExecutionService.Outcome.COMPLETED, TransferExecutionService.Outcome.DUPLICATE);
        assertBalances("75.00", "25.00");
        assertThat(markerCount()).isEqualTo(1);
    }

    @Test
    void concurrentDifferentTransfersCannotOverspendAccount() throws Exception {
        var first = accept("T1", source, destination, "75.00");
        var second = accept("T2", source, destination, "75.00");
        assertThat(concurrently(first, second)).containsExactlyInAnyOrder(
                TransferExecutionService.Outcome.COMPLETED, TransferExecutionService.Outcome.REJECTED);
        assertBalances("25.00", "75.00");
        assertThat(markerCount()).isEqualTo(2);
    }

    @Test
    void oppositeDirectionTransfersLockAccountsInSameOrder() throws Exception {
        jdbc.update("UPDATE accounts SET balance = 100 WHERE account_id = ?", destination);
        var forward = accept("T1", source, destination, "10.00");
        var reverse = accept("T2", destination, source, "10.00");
        assertThat(concurrently(forward, reverse)).containsOnly(TransferExecutionService.Outcome.COMPLETED);
        assertBalances("100.00", "100.00");
        assertThat(markerCount()).isEqualTo(2);
    }

    @Test
    void invalidKeyUnknownRequestAndAlteredPayloadNeverMoveFunds() {
        var event = accept("T1", source, destination, "25.00");
        assertThatThrownBy(() -> execution.execute(destination, event)).isInstanceOf(InvalidTransferEventException.class);
        var altered = new TransferRequested(1, event.transferId(), source, destination,
                new BigDecimal("26.00"), "USD", event.requestedAt());
        assertThatThrownBy(() -> execution.execute(source, altered)).isInstanceOf(InvalidTransferEventException.class);
        var unknown = new TransferRequested(1, prefix + "-unknown", source, destination,
                new BigDecimal("25.00"), "USD", event.requestedAt());
        assertThatThrownBy(() -> execution.execute(source, unknown)).isInstanceOf(InvalidTransferEventException.class);
        assertBalances("100.00", "0.00");
        assertThat(markerCount()).isZero();
    }

    @Test
    void destinationOverflowIsRejectedWithoutDebit() {
        jdbc.update("UPDATE accounts SET balance = 99999999999999999.99 WHERE account_id = ?", destination);
        var event = accept("T1", source, destination, "1.00");
        assertThat(execution.execute(source, event)).isEqualTo(TransferExecutionService.Outcome.REJECTED);
        assertThat(reason(event)).isEqualTo("DESTINATION_BALANCE_LIMIT");
        assertBalances("100.00", "99999999999999999.99");
    }

    private TransferRequested accept(String suffix, String from, String to, String amount) {
        var request = new CreateTransferRequest(prefix + "-" + suffix, from, to, new BigDecimal(amount), "USD");
        var accepted = acceptance.accept(request);
        return new TransferRequested(1, request.transferId(), from, to, request.amount(), "USD", accepted.requestedAt());
    }

    private List<TransferExecutionService.Outcome> concurrently(TransferRequested a, TransferRequested b) throws Exception {
        var start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> { start.await(); return execution.execute(a.sourceAccountId(), a); });
            var second = executor.submit(() -> { start.await(); return execution.execute(b.sourceAccountId(), b); });
            start.countDown();
            return List.of(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS));
        }
    }

    private void assertBalances(String from, String to) {
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE account_id = ?", BigDecimal.class, source))
                .isEqualByComparingTo(from);
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE account_id = ?", BigDecimal.class, destination))
                .isEqualByComparingTo(to);
    }

    private String status(TransferRequested event) {
        return jdbc.queryForObject("SELECT status FROM transfers WHERE transfer_id = ?", String.class, event.transferId());
    }

    private String reason(TransferRequested event) {
        return jdbc.queryForObject("SELECT rejection_reason FROM transfers WHERE transfer_id = ?", String.class, event.transferId());
    }

    private long markerCount() {
        return jdbc.queryForObject("SELECT count(*) FROM processed_transfers WHERE transfer_id LIKE ?", Long.class, prefix + "%");
    }
}

package org.example.transfer.model;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class TransferRequestedTest {
    private static final ValidatorFactory FACTORY = Validation.buildDefaultValidatorFactory();
    private static final Validator VALIDATOR = FACTORY.getValidator();

    @AfterAll
    static void closeFactory() {
        FACTORY.close();
    }

    @Test
    void acceptsValidUsdTransfer() {
        assertThat(VALIDATOR.validate(event("account-B", "25.00", "USD"))).isEmpty();
    }

    @Test
    void rejectsZeroNegativeAndSubCentAmounts() {
        for (String amount : new String[]{"0.00", "-1.00", "0.001", "1.001"}) {
            assertThat(VALIDATOR.validate(event("account-B", amount, "USD")))
                    .extracting(v -> v.getPropertyPath().toString()).contains("amount");
        }
    }

    @Test
    void rejectsSameAccountAndUnsupportedCurrency() {
        assertThat(VALIDATOR.validate(event("account-A", "25.00", "EUR")))
                .extracting(v -> v.getPropertyPath().toString())
                .contains("distinctAccounts", "currency");
    }

    @Test
    void rejectsMissingFieldsAndUnknownVersion() {
        var event = new TransferRequested(2, "", null, "", null, null, null);
        assertThat(VALIDATOR.validate(event))
                .extracting(v -> v.getPropertyPath().toString())
                .contains("eventVersion", "transferId", "sourceAccountId",
                        "destinationAccountId", "amount", "currency", "requestedAt");
    }

    private TransferRequested event(String destination, String amount, String currency) {
        return new TransferRequested(1, "lab-T100", "account-A", destination,
                new BigDecimal(amount), currency, Instant.parse("2026-10-14T12:00:00Z"));
    }
}

package org.example.transfer.model;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.Instant;

/** Version 1 supports USD transfers. Monetary values use decimal arithmetic. */
public record TransferRequested(
        @Min(1) @Max(1) int eventVersion,
        @NotBlank @Size(max = 64) String transferId,
        @NotBlank @Size(max = 64) String sourceAccountId,
        @NotBlank @Size(max = 64) String destinationAccountId,
        @NotNull @DecimalMin("0.01") @Digits(integer = 17, fraction = 2) BigDecimal amount,
        @NotNull @Pattern(regexp = "USD") String currency,
        @NotNull Instant requestedAt
) {
    @AssertTrue(message = "source and destination accounts must differ")
    public boolean isDistinctAccounts() {
        return sourceAccountId == null || !sourceAccountId.equals(destinationAccountId);
    }
}

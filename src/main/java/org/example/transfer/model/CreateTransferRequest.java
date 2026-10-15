package org.example.transfer.model;

import java.math.BigDecimal;

/** The caller supplies a stable transfer ID; the service assigns version and time. */
public record CreateTransferRequest(
        String transferId,
        String sourceAccountId,
        String destinationAccountId,
        BigDecimal amount,
        String currency
) {
}

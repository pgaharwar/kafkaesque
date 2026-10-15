package org.example.transfer;

import java.time.Instant;

public record TransferAcceptance(String transferId, String status, Instant requestedAt, boolean created) {
}

package org.example.transfer.model;

import java.time.Instant;

public record TransferAcceptance(String transferId, String status, Instant requestedAt, boolean created) {
}

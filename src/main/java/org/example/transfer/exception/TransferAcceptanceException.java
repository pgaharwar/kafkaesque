package org.example.transfer.exception;

public class TransferAcceptanceException extends RuntimeException {
    public enum Reason { ACCOUNT_NOT_FOUND, CONFLICT }

    private final Reason reason;

    public TransferAcceptanceException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}

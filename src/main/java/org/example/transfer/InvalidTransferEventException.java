package org.example.transfer;

public class InvalidTransferEventException extends RuntimeException {
    public InvalidTransferEventException(String message) {
        super(message);
    }
}

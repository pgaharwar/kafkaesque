package org.example.transfer.api;

import org.example.transfer.exception.TransferAcceptanceException;

import jakarta.validation.ConstraintViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = TransferController.class)
public class TransferExceptionHandler {
    @ExceptionHandler(ConstraintViolationException.class)
    public ProblemDetail invalidRequest(ConstraintViolationException exception) {
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Transfer request is invalid");
        problem.setProperty("errors", exception.getConstraintViolations().stream()
                .map(v -> v.getPropertyPath() + ": " + v.getMessage()).sorted().toList());
        return problem;
    }

    @ExceptionHandler(TransferAcceptanceException.class)
    public ProblemDetail rejectedRequest(TransferAcceptanceException exception) {
        var status = switch (exception.reason()) {
            case ACCOUNT_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case CONFLICT -> HttpStatus.CONFLICT;
        };
        return ProblemDetail.forStatusAndDetail(status, exception.getMessage());
    }
}

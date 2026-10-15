package org.example.transfer.api;

import org.example.transfer.model.CreateTransferRequest;
import org.example.transfer.model.TransferAcceptance;
import org.example.transfer.service.TransferAcceptanceService;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/transfers")
public class TransferController {
    private final TransferAcceptanceService service;

    public TransferController(TransferAcceptanceService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<TransferAcceptance> accept(@RequestBody CreateTransferRequest request) {
        var result = service.accept(request);
        return ResponseEntity.status(result.created() ? HttpStatus.ACCEPTED : HttpStatus.OK).body(result);
    }
}

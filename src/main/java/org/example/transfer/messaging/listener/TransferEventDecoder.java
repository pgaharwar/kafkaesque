package org.example.transfer.messaging.listener;

import org.example.transfer.exception.InvalidTransferEventException;
import org.example.transfer.model.TransferRequested;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;

@Component
public class TransferEventDecoder {
    private final JsonMapper json;

    public TransferEventDecoder(JsonMapper json) {
        this.json = json;
    }

    public TransferRequested decode(String payload) {
        try {
            var node = json.readTree(payload);
            if (node == null || !node.isObject() || node.get("eventVersion") == null
                    || !node.get("eventVersion").isInt()) {
                throw new InvalidTransferEventException("Event must be an object with an integer eventVersion");
            }
            return new TransferRequested(node.get("eventVersion").intValue(),
                    text(node, "transferId"), text(node, "sourceAccountId"), text(node, "destinationAccountId"),
                    new BigDecimal(text(node, "amount")), text(node, "currency"),
                    Instant.parse(text(node, "requestedAt")));
        } catch (InvalidTransferEventException exception) {
            throw exception;
        } catch (RuntimeException exception) {
            // Do not include the raw record in exception messages or API responses.
            throw new InvalidTransferEventException("Invalid transfer event JSON, decimal or timestamp");
        }
    }

    private String text(JsonNode node, String field) {
        var value = node.get(field);
        if (value == null || !value.isString()) {
            throw new InvalidTransferEventException("Event field must be a string: " + field);
        }
        return value.asString();
    }
}

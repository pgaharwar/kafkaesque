package org.example.transfer.messaging.listener;

import org.example.transfer.exception.InvalidTransferEventException;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TransferEventDecoderTest {
    private final TransferEventDecoder decoder = new TransferEventDecoder(JsonMapper.builder().build());
    private final String valid = """
            {"eventVersion":1,"transferId":"T1","sourceAccountId":"A","destinationAccountId":"B",
             "amount":"25.00","currency":"USD","requestedAt":"2026-10-14T12:00:00Z"}
            """;

    @Test
    void decodesDecimalStringWithoutFloatingPointConversion() {
        assertThat(decoder.decode(valid).amount().toPlainString()).isEqualTo("25.00");
    }

    @Test
    void rejectsNumericAmountsMalformedJsonAndTombstones() {
        for (String invalid : new String[]{valid.replace("\"25.00\"", "25.00"), "{", "null", "{}"}) {
            assertThatThrownBy(() -> decoder.decode(invalid)).isInstanceOf(InvalidTransferEventException.class);
        }
        assertThatThrownBy(() -> decoder.decode(null)).isInstanceOf(InvalidTransferEventException.class);
    }
}

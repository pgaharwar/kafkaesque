# TransferRequested, version 1

Topic: transfer-requests. Record key: sourceAccountId, UTF-8 string. Record value:
JSON object. The producer must ensure the key matches the value's source account.

```json
{
  "eventVersion": 1,
  "transferId": "lab-T100",
  "sourceAccountId": "account-A",
  "destinationAccountId": "account-B",
  "amount": "25.00",
  "currency": "USD",
  "requestedAt": "2026-10-14T12:00:00Z"
}
```

Identifiers are nonblank, case-sensitive strings of at most 64 characters;
source and destination must differ. Transfer ID is the stable business identity
used for deduplication, not Kafka's producer ID. Reuse with different business
content must be rejected by the application.

Version 1 accepts USD only, positive amounts of at least 0.01 with at most two
fractional digits and 17 integer digits. Use BigDecimal, never float/double.
The database representation is NUMERIC(19,2). The wire contract uses a decimal
string. TransferOutbox constructs the JSON fields explicitly, and the PostgreSQL
integration test verifies the stored amount is a JSON string and the timestamp
matches the accepted request. The publisher must send this stored payload.

requestedAt is a UTC instant assigned when the service accepts the request.
It is retained unchanged during retries. It does not define global processing
order, and old timestamps must remain acceptable during replay.

The Java record declares Jakarta validation constraints. Construction alone
does not validate it: invoke validation at the API and consumer boundaries.
Reject unsupported versions before processing. Database account existence,
sufficient funds, currency compatibility, concurrency control and deduplication
are business checks implemented transactionally in subsequent steps.

No processing guarantee follows from this contract alone. Consumers must
validate key/value agreement and tolerate duplicate delivery. Contract changes
require compatibility review and producer/consumer tests before rollout.

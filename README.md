# Kafkaesque

Java 21 transfer-processing practice with Spring Boot, Kafka and PostgreSQL.
See DESIGN.md for design decisions and remaining production controls.

## Change history

After each meaningful learning step, run the relevant checks, commit the working
change with a descriptive message, and push it to the private kafkaesque GitHub
repository. The first commit is a baseline of the work completed before Git was
initialized. Do not commit local secrets or generated build output.

## Local development

Start Docker Desktop, then run:

```bash
docker compose up -d --wait
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

The local profile binds HTTP to 127.0.0.1:8080 and connects to the three
published Kafka broker ports and PostgreSQL on localhost:5432. Its credentials
are for the development database only. Run the Main class with active profile
`local` for debugging in IntelliJ.

```bash
curl --fail http://localhost:8080/actuator/health
curl --fail http://localhost:8080/actuator/health/readiness
```

Shared configuration requires DB_URL, DB_USERNAME, DB_PASSWORD and
KAFKA_BOOTSTRAP_SERVERS when the local profile is not active. Supply deployment
credentials through external secrets. Production transport authentication,
authorization, restricted database roles and other controls in DESIGN.md remain
to be implemented.

Flyway manages schema migrations; V1 creates accounts, transfers, outbox_events
and processed_transfers. Never edit an applied migration; add a new version.
Check the schema constraints without retaining test data:

```bash
docker compose exec -T postgres psql -U transfers -d transfers -f - < infra/postgres/verify-schema.sql
```

The health endpoint checks
database connectivity. Readiness includes database health but does not yet
verify Kafka connectivity. Kafka connectivity will be exercised when we add
the consumer. Transfer acceptance and outbox publishing are implemented;
transfer execution is pending. Publisher integration tests also verify Kafka connectivity.

## Accept a transfer

Create local practice accounts explicitly (this preserves existing balances):

```bash
docker compose exec -T postgres psql -U transfers -d transfers -f - < infra/postgres/seed-local-accounts.sql
curl -i http://localhost:8080/api/transfers \
  -H 'Content-Type: application/json' \
  -d '{"transferId":"api-T100","sourceAccountId":"account-A","destinationAccountId":"account-B","amount":"25.00","currency":"USD"}'
```

A new request returns HTTP 202 with PENDING status after the database transaction
commits. The same transfer ID and business details return HTTP 200 and the stored
result without another outbox event. Reusing that ID with different details
returns 409. Invalid fields return 400; missing accounts return 404.

Acceptance records the transfer and its outbox event atomically. It does not
reserve funds or change balances. The scheduled publisher subsequently sends
the committed outbox event to Kafka. The consumer will determine
the execution outcome transactionally. Callers must retain and reuse the same
transfer ID after an ambiguous HTTP outcome. Authentication and account ownership
checks remain deployment requirements before exposing this API beyond local use.

Run unit tests with `./mvnw test`. With Docker running, run
`./mvnw verify -Pintegration-tests` for HTTP, concurrent duplicate, rollback and
Kafka publication tests. Testcontainers starts disposable PostgreSQL/Kafka
instances; these tests do not use the Compose database or topic. The isolated
Kafka broker tests application behavior, while the Compose cluster is used for
three-replica durability/failover exercises.

## Outbox publisher

The local profile enables `app.outbox.enabled`. Other environments must enable
it deliberately. One event is attempted per one-second polling interval, with a
30-second pause after failure. These are initial small-volume settings to measure
under load, not an established throughput target. One PostgreSQL transaction-
scoped advisory lock serializes dispatchers across application instances.

The publisher reads the oldest visible pending row by created_at/event_id,
sends the stored JSON with record_key and an outbox-event-id header, waits for
Kafka acknowledgment, then marks the row published and commits. The transaction
holds a database connection and locks while awaiting Kafka; send blocking and
acknowledgment waits are bounded. The publication marker does not mean the
consumer executed the transfer.

This is at-least-once delivery. If Kafka accepts an event but the publication
marker fails to commit, the same event is sent again. Producer idempotence does
not suppress that new application send. Consumer business deduplication is still
required. An integration test proves this by failing the database marker after
a real Kafka acknowledgment and observing two records with the same event ID.

The dispatcher preserves its selected send order, and equal keys share a
partition under stable partitioning. It does not establish a business order
between concurrently accepted requests. Strict per-account business sequencing
would need an explicit sequence and dispatch/consumer rules.

Pending rows are retained indefinitely and are never silently skipped. An
unpublishable oldest row blocks later rows until repaired; operations must monitor
backlog age and size, not only HTTP health. Counters `outbox.publications` track
published/failed attempts; production export, alerts, backlog gauges and published
row cleanup remain to be added. A prolonged broker outage can leave the API healthy
while the outbox grows.

## Topic provisioning

Compose runs kafka-init to create and validate transfer-requests. Inspect its
exit status and logs; a failed initializer must block deployment.

```bash
docker compose ps -a kafka-init
docker compose logs kafka-init
```

The previous combined-role cluster is saved in compose.combined.yaml and uses
different volumes. Only one topology may run at a time because host ports overlap.

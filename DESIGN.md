# Transfer processing design

## Scope and assumptions

Build incrementally as a small production transfer-processing service, with a
local Docker environment for development and failure experiments. Each learning
step is explained and verified before proceeding on the user's "next".

Initial assumptions: one region, modest traffic, prioritize durable acceptance
and correct balances over uninterrupted write availability. Throughput, latency,
retention, recovery time and recovery point objectives remain to be quantified.
Three topic partitions are a starting value to validate by load testing.

## Target architecture

- Java 21, Spring Boot/Spring Kafka, Maven Wrapper and pinned dependency versions.
- PostgreSQL is the system of record. Accept a transfer and its outbox event in
  one database transaction; publish committed outbox records asynchronously.
- Stable transfer IDs and request idempotency prevent duplicate business actions.
- Consumers commit database effects and deduplication records atomically before
  acknowledging Kafka. Account concurrency control protects balances.
- Events have an explicit versioned contract. Key transfer requests by source
  account ID; plan partition-count changes around ordering requirements.
- Producers use acknowledgments from all ISR and idempotence. Delivery is at
  least once; consumers tolerate replay, including application-level resends.
- Provision topics explicitly and validate existing topic settings. Disable
  automatic topic creation. Manage changes through reviewed migrations.
- Three Kafka brokers, replication factor three and minimum ISR two. For a
  self-managed production deployment, use three separate KRaft controllers;
  spread replicas and controllers across independent failure domains.
- Use TLS, authenticated identities, least-privilege Kafka ACLs, restricted
  database roles and external secrets in deployment.
- Version database migrations. Define bounded retries, dead-letter handling and
  a controlled replay procedure, including their effect on account ordering.
- Add health/readiness checks, structured logs, metrics and alerts for lag,
  under-replicated partitions, quorum health, outbox backlog and database health.
- Automate builds and meaningful integration/failure tests. Verify database
  backup restoration and recovery procedures before deployment.

## Current local implementation

Java classes stay grouped within the transfer feature, with api, model, service,
persistence, messaging.publisher, messaging.listener, config, health and exception
subpackages. Tests mirror that structure. Package boundaries preserve the
separate Spring beans required for transactional service and dispatcher calls.

Compose currently uses three dedicated controllers (IDs 1–3) and three brokers
(IDs 4–6) on one Mac,
plaintext listeners bound to loopback, a single PostgreSQL container and local
credentials. Volumes persist data but are not backups. The PostgreSQL bootstrap
user is not an appropriate application role for deployment.

The topic initializer creates transfer-requests with three partitions, three
replicas and minimum ISR two, then validates these values on existing topics.
Automatic topic creation is disabled. The API accepts validated transfer requests
and stores each request and its outbox event in one database transaction. Transfer
ID uniqueness handles concurrent duplicate submissions; conflicting ID reuse is
rejected. The scheduled Spring Kafka publisher sends committed outbox JSON with
the source-account key, then marks it published only after acknowledgment. It
serializes dispatchers with a transaction-scoped advisory lock, retains failed
rows for retry and records attempt counters. A Kafka acknowledgment followed by
database failure can cause duplicate publication; isolated integration tests
prove that replay uses the same business payload and event ID. Consumer
execution now commits balance changes, final outcome and a stable processing
marker atomically, then the Kafka listener acknowledges. Invalid/unaccepted
events stop the listener and fail readiness; business rejections commit and
acknowledge normally. Dedicated tests cover rollback after debit, concurrent
duplicates, overspending, opposite transfers, Kafka offset commits and malformed
event handling. The other controls listed above
are pending. This Compose file is a development environment, not a production
deployment manifest.

## Next infrastructure step

The agreed topic policy is cleanup.policy=delete, retention.ms=604800000
(seven days), and retention.bytes=-1. Provisioning validates these explicit
overrides. Migration 001 applies the policy to the previously created topic.
Seven days is the initial replay window; traffic and disk capacity must be
measured before deployment. PostgreSQL holds durable business history.

The separated topology uses project kafkaesque-separated and a new cluster ID
with fresh volumes. The previous cluster is stopped; its kafkaesque_* volumes
remain intact and its configuration is saved in compose.combined.yaml. No records
were migrated between clusters. To restore the previous lab, first stop the
current project without deleting volumes, then use docker compose -f
compose.combined.yaml up -d. Both projects use the same host ports and must not
run simultaneously.

## Alignment with the Kafka prep session

Keep TransferRequested keyed by sourceAccountId, acknowledge only after consumer
database commit, and prove replay safety through a deliberate crash between
commit and acknowledgment. Producer idempotence does not deduplicate separate
application sends. The outbox foundation is introduced early because the agreed
small-production design requires durable acceptance across Kafka outages.

Progress: infrastructure, console producer/consumer, event validation, schema and
transactional API acceptance, Spring Kafka outbox publication and transactional
consumer execution/deduplication are implemented. Next perform the deliberate
consumer crash between database commit and acknowledgment. Follow with
crash/replay, retries/DLQ and outbox failure/recovery exercises. RabbitMQ and IBM MQ
remain later practice modules.

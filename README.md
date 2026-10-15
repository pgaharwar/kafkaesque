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
the producer and consumer. No transfer execution is implemented yet.

## Topic provisioning

Compose runs kafka-init to create and validate transfer-requests. Inspect its
exit status and logs; a failed initializer must block deployment.

```bash
docker compose ps -a kafka-init
docker compose logs kafka-init
```

The previous combined-role cluster is saved in compose.combined.yaml and uses
different volumes. Only one topology may run at a time because host ports overlap.

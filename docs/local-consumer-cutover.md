# Local practice consumer cutover

The separated Compose cluster initially received three console-only events:
lab-T100, lab-T101 and lab-T102. They demonstrated partitioning before the API
existed and have no accepted transfer rows. Executing them would violate the
system-of-record contract. They remain in Kafka for inspection.

Before first enabling the local transfer-executor-v1 group, the inactive group's
starting offsets are explicitly set to exclude only these known demonstration
records:

| Partition | Excluded console offsets | Next offset |
| --- | --- | --- |
| 0 | 0 (lab-T101) | 1 |
| 1 | 0 and 1 (lab-T100, lab-T102) | 2 |
| 2 | none | 0 |

The valid api-T100 event is partition 1, offset 2, and is included for execution.
This cutover is specific to this inspected local cluster. It is not a general
deployment migration and must not be repeated on an active or production group.

With the application stopped and the offsets verified, the local commands are:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 --group transfer-executor-v1 --reset-offsets --topic transfer-requests:0 --to-offset 1 --execute
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 --group transfer-executor-v1 --reset-offsets --topic transfer-requests:1 --to-offset 2 --execute
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 --group transfer-executor-v1 --reset-offsets --topic transfer-requests:2 --to-offset 0 --execute
```

A new empty cluster needs no cutover. Its consumer starts at earliest and the API
and outbox provide accepted events. Future invalid events stop this initial
consumer rather than being silently dropped; reviewed retry/DLQ recovery follows
in a later practice step.

#!/bin/bash
set -euo pipefail

readonly bootstrap='kafka-1:19092,kafka-2:19092,kafka-3:19092'
readonly topic='transfer-requests'
readonly kafka_topics='/opt/kafka/bin/kafka-topics.sh'

"$kafka_topics" --bootstrap-server "$bootstrap" \
  --create --if-not-exists --topic "$topic" \
  --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config cleanup.policy=delete \
  --config retention.ms=604800000 \
  --config retention.bytes=-1

description=$("$kafka_topics" --bootstrap-server "$bootstrap" \
  --describe --topic "$topic")
printf '%s\n' "$description"

# Validate metadata rather than changing an existing topic implicitly.
if ! printf '%s\n' "$description" | awk '
  /PartitionCount:/ {
    for (i = 1; i <= NF; i++) {
      if ($i == "PartitionCount:" && $(i + 1) == "3") partitions_ok = 1
      if ($i == "ReplicationFactor:" && $(i + 1) == "3") replication_ok = 1
    }
    for (i = 1; i <= NF; i++) {
      if ($i == "Configs:") {
        n = split($(i + 1), configs, ",")
        for (j = 1; j <= n; j++) {
          if (configs[j] == "min.insync.replicas=2") isr_ok = 1
          if (configs[j] == "cleanup.policy=delete") cleanup_ok = 1
          if (configs[j] == "retention.ms=604800000") retention_ok = 1
          if (configs[j] == "retention.bytes=-1") size_ok = 1
        }
      }
    }
  }
  END { exit !(partitions_ok && replication_ok && isr_ok && cleanup_ok && retention_ok && size_ok) }
'; then
  printf 'ERROR: %s must have 3 partitions, replication factor 3, min.insync.replicas=2, cleanup.policy=delete, retention.ms=604800000 and retention.bytes=-1. Review a topic migration before continuing.\n' "$topic" >&2
  exit 1
fi

printf 'Topic %s configuration verified.\n' "$topic"

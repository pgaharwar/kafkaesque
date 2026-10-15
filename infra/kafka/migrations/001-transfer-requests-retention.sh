#!/bin/bash
set -euo pipefail

# Explicit, repeatable migration for the topic created before retention was set.
/opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --entity-type topics \
  --entity-name transfer-requests \
  --alter \
  --add-config 'cleanup.policy=delete,retention.ms=604800000,retention.bytes=-1'

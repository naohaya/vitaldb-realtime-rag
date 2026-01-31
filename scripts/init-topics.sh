#!/usr/bin/env bash
set -e

BOOTSTRAP=${BOOTSTRAP:-localhost:9092}

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic vitals_raw --partitions 1 --replication-factor 1

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic vitals_windows --partitions 1 --replication-factor 1

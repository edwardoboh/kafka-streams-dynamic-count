#!/bin/bash
/bin/kafka-topics --create --if-not-exists --topic sentence \
  --bootstrap-server kafka-service:29092 \
  --partitions 1 \
  --replication-factor 1

/bin/kafka-topics --create --if-not-exists --topic word \
  --bootstrap-server kafka-service:29092 \
  --partitions 1 \
  --replication-factor 1
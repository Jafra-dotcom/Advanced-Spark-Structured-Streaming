#!/bin/bash

docker exec -it kafka kafka-topics \
  --create \
  --topic events \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

echo "Topic 'events' created."
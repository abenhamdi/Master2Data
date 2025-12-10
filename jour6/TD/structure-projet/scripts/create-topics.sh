#!/bin/bash
set -e

echo "Création des topics Kafka..."

# Configuration
KAFKA_CONTAINER="kafka"
REPLICATION_FACTOR=1
PARTITIONS_RAW=6
PARTITIONS_ENRICHED=6
PARTITIONS_ALERTS=3
PARTITIONS_DLQ=1

# Fonction pour créer un topic
create_topic() {
    local topic_name=$1
    local partitions=$2
    local retention_ms=$3
    
    echo "  - Création du topic: $topic_name ($partitions partitions, retention: $retention_ms ms)"
    
    docker exec $KAFKA_CONTAINER kafka-topics.sh \
        --create \
        --bootstrap-server localhost:9092 \
        --topic $topic_name \
        --partitions $partitions \
        --replication-factor $REPLICATION_FACTOR \
        --config compression.type=snappy \
        --config retention.ms=$retention_ms \
        --config segment.ms=3600000 \
        --if-not-exists
}

# Création des topics
create_topic "iot-raw-events" $PARTITIONS_RAW 604800000        # 7 jours
create_topic "iot-enriched-events" $PARTITIONS_ENRICHED 2592000000  # 30 jours
create_topic "iot-alerts" $PARTITIONS_ALERTS 7776000000        # 90 jours
create_topic "iot-dlq" $PARTITIONS_DLQ 2592000000              # 30 jours

echo ""
echo "Topics créés avec succès !"
echo ""
echo "Liste des topics:"
docker exec $KAFKA_CONTAINER kafka-topics.sh \
    --list \
    --bootstrap-server localhost:9092

echo ""
echo "Détails des topics:"
docker exec $KAFKA_CONTAINER kafka-topics.sh \
    --describe \
    --bootstrap-server localhost:9092


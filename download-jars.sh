#!/bin/bash
# Download Kafka connector JARs to local cache

CONNECTORS_DIR="./connectors"

echo "Downloading Kafka connector JARs to local cache..."

# Download Kafka connector
if [ ! -f "${CONNECTORS_DIR}/flink-connector-kafka-3.2.0-1.18.jar" ]; then
    echo "Downloading Kafka connector..."
    wget -P "${CONNECTORS_DIR}" \
        https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/3.2.0-1.18/flink-connector-kafka-3.2.0-1.18.jar
else
    echo "Kafka connector already cached"
fi

# Download Kafka clients
if [ ! -f "${CONNECTORS_DIR}/kafka-clients-3.2.0.jar" ]; then
    echo "Downloading Kafka clients..."
    wget -P "${CONNECTORS_DIR}" \
        https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.0/kafka-clients-3.2.0.jar
else
    echo "Kafka clients already cached"
fi

echo "All JARs cached locally!"
#!/bin/bash
# Documentation: docs/kafka-concepts/topic-configuration.md
#
# Kafka Topic Creation Script
# Creates all topics required for the Order Management System

set -e

echo "======================================"
echo "Kafka Topic Setup Script"
echo "======================================"
echo ""

# Kafka bootstrap server
BOOTSTRAP_SERVER="localhost:9092"

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 10

# Function to create topic
create_topic() {
    local topic_name=$1
    local partitions=$2
    local replication_factor=$3
    local description=$4

    echo "Creating topic: $topic_name"
    echo "  - Partitions: $partitions"
    echo "  - Replication Factor: $replication_factor"
    echo "  - Description: $description"

    docker exec kafka1 kafka-topics --create \
        --bootstrap-server $BOOTSTRAP_SERVER \
        --topic $topic_name \
        --partitions $partitions \
        --replication-factor $replication_factor \
        --if-not-exists \
        --config min.insync.replicas=2 \
        --config retention.ms=604800000

    echo "✓ Topic '$topic_name' created successfully"
    echo ""
}

echo "Creating Order Management Topics..."
echo "------------------------------------"

# Main Event Topics
create_topic "order.created" 3 2 "Order creation events"
create_topic "order.updated" 3 2 "Order update events"
create_topic "order.cancelled" 3 2 "Order cancellation events"

create_topic "payment.processed" 3 2 "Successful payment events"
create_topic "payment.failed" 3 2 "Failed payment events"

create_topic "inventory.reserved" 3 2 "Inventory reservation events"
create_topic "inventory.released" 3 2 "Inventory release events"

create_topic "notification.email" 3 2 "Email notification events"
create_topic "notification.sms" 3 2 "SMS notification events"

# Dead Letter Topics
create_topic "payment.dlt" 3 2 "Payment service dead letter topic"
create_topic "inventory.dlt" 3 2 "Inventory service dead letter topic"

# Retry Topics
create_topic "payment.retry" 3 2 "Payment service retry topic"

# Analytics Topics (for Kafka Streams)
create_topic "analytics.order-metrics" 3 2 "Order analytics metrics"

echo "------------------------------------"
echo "All topics created successfully!"
echo ""

# List all topics
echo "Listing all topics:"
docker exec kafka1 kafka-topics --list --bootstrap-server $BOOTSTRAP_SERVER

echo ""
echo "======================================"
echo "Topic Setup Complete!"
echo "View topics in Kafdrop: http://localhost:9000"
echo "======================================"

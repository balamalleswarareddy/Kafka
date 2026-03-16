#!/bin/bash
# Documentation: docs/kafka-concepts/monitoring.md
#
# Consumer Lag Monitoring Script
# Displays real-time consumer lag for all consumer groups

set -e

BOOTSTRAP_SERVER="localhost:9092"

echo "======================================"
echo "Kafka Consumer Lag Monitor"
echo "======================================"
echo ""

# Get all consumer groups
echo "Fetching consumer groups..."
CONSUMER_GROUPS=$(docker exec kafka1 kafka-consumer-groups \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --list 2>/dev/null)

if [ -z "$CONSUMER_GROUPS" ]; then
    echo "No consumer groups found."
    exit 0
fi

echo "Found consumer groups:"
echo "$CONSUMER_GROUPS"
echo ""

# Monitor each consumer group
for GROUP in $CONSUMER_GROUPS; do
    echo "------------------------------------"
    echo "Consumer Group: $GROUP"
    echo "------------------------------------"
    
    docker exec kafka1 kafka-consumer-groups \
        --bootstrap-server $BOOTSTRAP_SERVER \
        --group $GROUP \
        --describe 2>/dev/null || echo "Failed to describe group: $GROUP"
    
    echo ""
done

echo "======================================"
echo "Monitoring Complete"
echo "======================================"

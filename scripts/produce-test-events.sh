#!/bin/bash
# Documentation: docs/getting-started/testing.md
#
# Test Event Producer Script
# Produces sample events for manual testing

set -e

BOOTSTRAP_SERVER="localhost:9092"

echo "======================================"
echo "Kafka Test Event Producer"
echo "======================================"
echo ""

echo "Producing test order event..."

ORDER_EVENT='{"orderId":"ORDER-TEST-001","customerId":"CUST-001","totalAmount":99.99,"status":"CREATED","timestamp":"'$(date -u +"%Y-%m-%dT%H:%M:%SZ")'"}'

echo "$ORDER_EVENT" | docker exec -i kafka1 kafka-console-producer \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --topic order.created \
    --property "parse.key=false"

echo "✓ Test event produced to topic 'order.created'"
echo ""
echo "View event in Kafdrop: http://localhost:9000"
echo "======================================"

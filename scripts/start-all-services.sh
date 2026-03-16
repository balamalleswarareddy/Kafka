#!/bin/bash
# Start all microservices in background

echo "Starting all microservices..."
echo "======================================"

cd "$(dirname "$0")/.."

# Start Order Service
echo "Starting Order Service (Port 8081)..."
cd order-service && mvn spring-boot:run > ../logs/order-service.log 2>&1 &
echo $! > ../logs/order-service.pid

# Start Payment Service
echo "Starting Payment Service (Port 8082)..."
cd ../payment-service && mvn spring-boot:run > ../logs/payment-service.log 2>&1 &
echo $! > ../logs/payment-service.pid

# Start Inventory Service
echo "Starting Inventory Service (Port 8083)..."
cd ../inventory-service && mvn spring-boot:run > ../logs/inventory-service.log 2>&1 &
echo $! > ../logs/inventory-service.pid

# Start Notification Service
echo "Starting Notification Service (Port 8084)..."
cd ../notification-service && mvn spring-boot:run > ../logs/notification-service.log 2>&1 &
echo $! > ../logs/notification-service.pid

# Start Analytics Service
echo "Starting Analytics Service (Port 8085)..."
cd ../analytics-service && mvn spring-boot:run > ../logs/analytics-service.log 2>&1 &
echo $! > ../logs/analytics-service.pid

cd ..

echo "======================================"
echo "All services started!"
echo "Check logs in ./logs/ directory"
echo "======================================"

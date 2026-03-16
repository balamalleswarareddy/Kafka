# Getting Started with Apache Kafka Order Management System

## Introduction

Welcome to the **Apache Kafka Event-Driven Microservices Learning Project**! This guide will help you set up and run your first Kafka-powered order through the system.

## What You'll Learn

By following this guide, you'll understand:
- How to start a multi-broker Kafka cluster
- How event-driven microservices communicate
- How to create topics and produce/consume messages
- How to monitor Kafka with Kafdrop UI
- Real-world event choreography patterns

---

## Prerequisites

### Required Software

1. **Java Development Kit (JDK) 17+**
   ```bash
   java -version
   # Should show version 17 or higher
   ```

2. **Maven 3.9+**
   ```bash
   mvn -version
   ```

3. **Docker & Docker Compose**
   ```bash
   docker --version
   docker-compose --version
   ```

4. **At least 8GB RAM available for Docker**

### Optional But Recommended

- **IDE**: IntelliJ IDEA or VS Code with Java extensions
- **API Testing Tool**: Postman, Insomnia, or curl
- **Terminal**: iTerm2 (Mac), Windows Terminal, or similar

---

## Step 1: Start Kafka Infrastructure

### Understanding the Infrastructure

Our Docker Compose file starts:
- **3 Kafka Brokers** (for replication and high availability)
- **1 Zookeeper** (for cluster coordination)
- **Schema Registry** (for Avro schema management)
- **Kafdrop** (web UI for Kafka monitoring)
- **PostgreSQL** (database for microservices)

### Start All Services

```bash
# From project root directory
cd /app

# Start all infrastructure
docker-compose up -d

# Wait 30-60 seconds for services to initialize
```

### Verify Services Are Running

```bash
# Check all containers are up
docker-compose ps

# You should see:
# - zookeeper (port 2181)
# - kafka1, kafka2, kafka3 (ports 9092-9094)
# - schema-registry (port 8081)
# - kafdrop (port 9000)
# - postgres (port 5432)
```

### Verify Kafka Brokers

```bash
# Check Kafka broker logs
docker-compose logs kafka1 | grep "started"

# Should see: "[KafkaServer id=1] started"
```

### Access Kafdrop UI

Open browser: `http://localhost:9000`

You should see the Kafdrop interface showing:
- Broker list
- Topics (none yet)
- Consumer groups

---

## Step 2: Create Kafka Topics

### Understanding Topics

Kafka topics are:
- Named streams of events
- Divided into partitions for parallelism
- Replicated across brokers for fault tolerance

### Run Topic Creation Script

```bash
# Make script executable (if not already)
chmod +x scripts/setup-kafka-topics.sh

# Create all topics
./scripts/setup-kafka-topics.sh
```

### What Topics Are Created?

| Topic Name | Purpose | Partitions | Replication |
|-----------|---------|------------|--------------|
| order.created | New orders | 3 | 2 |
| order.updated | Order updates | 3 | 2 |
| payment.processed | Successful payments | 3 | 2 |
| payment.failed | Failed payments | 3 | 2 |
| payment.dlt | Dead letter messages | 3 | 2 |
| inventory.reserved | Reserved inventory | 3 | 2 |
| notification.email | Email notifications | 3 | 2 |

### Verify Topics in Kafdrop

Refresh Kafdrop UI (`http://localhost:9000`)

You should now see all topics listed.

### Explore Topic Details

Click on any topic (e.g., `order.created`) to see:
- Partition details
- Leader and replica assignments
- Configuration settings

---

## Step 3: Build Microservices

### Understanding the Build

We're building 5 Spring Boot microservices:
1. **order-service** (Port 8081) - Creates orders
2. **payment-service** (Port 8082) - Processes payments
3. **inventory-service** (Port 8083) - Manages inventory
4. **notification-service** (Port 8084) - Sends notifications
5. **analytics-service** (Port 8085) - Real-time analytics

### Build All Services

```bash
# From project root
mvn clean install

# This will:
# 1. Build kafka-common library
# 2. Generate Avro classes from schemas
# 3. Build all microservices
# 4. Run tests

# Expected time: 2-3 minutes
```

### What Gets Generated?

During build, Avro Maven plugin generates Java classes from `.avsc` schemas:
- `OrderCreatedEvent.java`
- `PaymentProcessedEvent.java`
- `PaymentFailedEvent.java`
- `InventoryReservedEvent.java`

These are type-safe event classes with schema validation.

---

## Step 4: Start Microservices

### Option A: Start in Separate Terminals (Recommended for Learning)

This lets you see logs from each service separately.

**Terminal 1 - Order Service:**
```bash
cd order-service
mvn spring-boot:run

# Wait for: "Started OrderServiceApplication in X seconds"
```

**Terminal 2 - Payment Service:**
```bash
cd payment-service
mvn spring-boot:run

# Wait for: "Started PaymentServiceApplication in X seconds"
```

**Terminal 3 - Inventory Service:**
```bash
cd inventory-service
mvn spring-boot:run
```

**Terminal 4 - Notification Service:**
```bash
cd notification-service
mvn spring-boot:run
```

**Terminal 5 - Analytics Service:**
```bash
cd analytics-service
mvn spring-boot:run
```

### Option B: Use Startup Script

```bash
./scripts/start-all-services.sh

# Logs are written to ./logs/ directory
```

### Verify Services Are Running

```bash
# Check health endpoints
curl http://localhost:8081/actuator/health  # Order Service
curl http://localhost:8082/actuator/health  # Payment Service
curl http://localhost:8083/actuator/health  # Inventory Service
curl http://localhost:8084/actuator/health  # Notification Service
curl http://localhost:8085/actuator/health  # Analytics Service

# All should return: {"status":"UP"}
```

---

## Step 5: Create Your First Order

### Understanding the Flow

When you create an order:
1. **Order Service** saves order to database
2. **Order Service** publishes `OrderCreatedEvent` to Kafka
3. **Payment Service** consumes event and processes payment
4. **Payment Service** publishes `PaymentProcessedEvent`
5. **Inventory Service** consumes payment event and reserves inventory
6. **Notification Service** consumes all events and logs notifications
7. **Analytics Service** processes events for real-time metrics

### Create an Order via REST API

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-001",
    "items": [
      {
        "productId": "PROD-001",
        "quantity": 2,
        "price": 29.99
      },
      {
        "productId": "PROD-002",
        "quantity": 1,
        "price": 49.99
      }
    ],
    "totalAmount": 109.97
  }'
```

### Expected Response

```json
{
  "orderId": "ORD-550e8400-e29b-41d4-a716-446655440000",
  "customerId": "CUST-001",
  "items": [
    {
      "productId": "PROD-001",
      "quantity": 2,
      "price": 29.99
    },
    {
      "productId": "PROD-002",
      "quantity": 1,
      "price": 49.99
    }
  ],
  "totalAmount": 109.97,
  "status": "CREATED",
  "createdAt": "2025-03-16T12:30:45.123Z"
}
```

---

## Step 6: Observe Event Flow

### Watch Service Logs

In your terminal windows, you should see:

**Order Service logs:**
```
INFO Publishing OrderCreatedEvent: orderId=ORD-xxx
INFO Saved OrderCreatedEvent to outbox
INFO Published outbox event to Kafka
```

**Payment Service logs:**
```
INFO Received OrderCreatedEvent: orderId=ORD-xxx, partition=1, offset=0
INFO Processing payment: orderId=ORD-xxx, amount=109.97
INFO Payment processed successfully
INFO Successfully processed and committed
```

**Inventory Service logs:**
```
INFO Received PaymentProcessedEvent: orderId=ORD-xxx
INFO Reserving inventory: productId=PROD-001, quantity=2
INFO Inventory reserved successfully
```

### Monitor in Kafdrop

1. Open Kafdrop: `http://localhost:9000`
2. Click on topic: `order.created`
3. Click "View Messages"
4. You should see your OrderCreatedEvent
5. Repeat for other topics

### Key Observations

✅ **Message Key**: Notice the order ID is used as message key  
✅ **Partition**: Message went to a specific partition  
✅ **Offset**: Each message has a unique offset  
✅ **Schema**: Message is in Avro format (binary)  
✅ **Timestamp**: Event timestamp is captured  

---

## Step 7: Check Consumer Groups

### Understanding Consumer Groups

Consumer groups enable:
- **Parallel processing**: Multiple consumers share partition load
- **Load balancing**: Kafka distributes partitions among group members
- **Fault tolerance**: If consumer dies, partitions reassigned

### Monitor Consumer Lag

```bash
./scripts/monitor-consumer-lag.sh
```

### What Is Consumer Lag?

**Consumer Lag** = (Latest Offset) - (Current Offset)

It shows how far behind a consumer is.

**Example Output:**
```
GROUP                              TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
payment-order-processor-group     order.created   0          5               5               0
payment-order-processor-group     order.created   1          3               3               0
payment-order-processor-group     order.created   2          2               2               0
```

**LAG = 0** means consumer is caught up ✅  
**LAG > 0** means consumer is falling behind ⚠️

---

## Step 8: Test Different Scenarios

### Scenario 1: High Volume Orders

```bash
# Create 10 orders rapidly
for i in {1..10}; do
  curl -X POST http://localhost:8081/api/orders \
    -H "Content-Type: application/json" \
    -d '{"customerId":"CUST-'$i'","items":[{"productId":"PROD-001","quantity":1,"price":29.99}],"totalAmount":29.99}'
  echo ""
done

# Check consumer lag
./scripts/monitor-consumer-lag.sh
```

**Learning Point**: Observe how Kafka distributes messages across partitions and consumers handle load.

### Scenario 2: Payment Failure

Payment service has 20% failure rate built-in.

Create multiple orders and observe:
- Some payments succeed → `payment.processed` topic
- Some payments fail → `payment.failed` topic

In Kafdrop, compare message counts in both topics.

### Scenario 3: Broker Failure

```bash
# Stop one Kafka broker
docker stop kafka2

# Create an order
curl -X POST http://localhost:8081/api/orders ...

# System still works! (replication factor = 2)

# Restart broker
docker start kafka2
```

**Learning Point**: Kafka's replication ensures availability even with broker failures.

---

## Step 9: View Real-Time Analytics

### Query Analytics Service

```bash
# Get orders per minute
curl http://localhost:8085/api/metrics/orders-per-minute

# Get total revenue
curl http://localhost:8085/api/metrics/total-revenue

# Get top products
curl http://localhost:8085/api/metrics/top-products
```

This demonstrates **Kafka Streams** processing events in real-time.

---

## Common Issues & Solutions

### Issue: Services won't start - "Address already in use"

**Solution**: Another process is using the port
```bash
# Find and kill process
lsof -ti:8081 | xargs kill -9
```

### Issue: Kafka broker not starting

**Solution**: Reset Kafka volumes
```bash
docker-compose down -v
docker-compose up -d
./scripts/setup-kafka-topics.sh
```

### Issue: "Schema not found" error

**Solution**: Verify Schema Registry is running
```bash
curl http://localhost:8081/subjects
# Should return list of schemas
```

### Issue: Consumer lag increasing

**Solution**: Consumers are slow or failing
```bash
# Check consumer logs for errors
cd payment-service && mvn spring-boot:run
# Look for exceptions
```

---

## Next Steps

Now that you've completed the basics:

1. **Explore the Code**
   - Read comments in Java files
   - Follow documentation references
   - Understand producer/consumer configurations

2. **Dive Into Concepts**
   - Read `docs/kafka-concepts/` documentation
   - Learn about partitioning, replication, consumer groups
   - Study Avro schemas and serialization

3. **Study Advanced Patterns**
   - Outbox Pattern (`docs/architecture/outbox-pattern.md`)
   - Saga Pattern (`docs/architecture/saga-pattern.md`)
   - Error handling and DLT

4. **Experiment**
   - Modify event schemas
   - Add new event types
   - Implement new microservices
   - Test failure scenarios

5. **Test and Monitor**
   - Run integration tests
   - Monitor consumer lag
   - Observe rebalancing
   - Check Kafka metrics

---

## Quick Reference

### Service Ports
- Order Service: `http://localhost:8081`
- Payment Service: `http://localhost:8082`
- Inventory Service: `http://localhost:8083`
- Notification Service: `http://localhost:8084`
- Analytics Service: `http://localhost:8085`
- Kafdrop UI: `http://localhost:9000`
- Schema Registry: `http://localhost:8081`
- PostgreSQL: `localhost:5432`

### Useful Commands

```bash
# Start infrastructure
docker-compose up -d

# Stop infrastructure
docker-compose down

# View Kafka logs
docker-compose logs -f kafka1

# List topics
docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --describe --topic order.created

# Monitor consumer groups
docker exec kafka1 kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Check service health
curl http://localhost:8081/actuator/health
```

---

## Congratulations! 🎉

You've successfully:
✅ Started a multi-broker Kafka cluster  
✅ Created topics with partitions and replication  
✅ Built and deployed event-driven microservices  
✅ Created your first order and observed event flow  
✅ Monitored consumers and consumer lag  
✅ Explored Kafka with Kafdrop UI  

You're now ready to dive deeper into Apache Kafka concepts!

---

**Next**: Read `docs/kafka-concepts/producers.md` to understand producer internals.

# Apache Kafka Event-Driven Microservices Learning Project

## 🚀 Production-Grade Order Management System

A comprehensive, production-ready Apache Kafka learning project demonstrating **event-driven microservices architecture** using Spring Boot, Kafka, and modern distributed systems patterns.

---

## 📖 What You'll Learn

This project demonstrates **ALL major Kafka concepts** within a single realistic microservices system:

### Core Kafka Architecture
- ✅ Multi-broker clusters with replication
- ✅ Topics, partitions, and consumer groups
- ✅ Leader election and ISR (In-Sync Replicas)
- ✅ Offset management and rebalancing

### Producer Patterns
- ✅ Idempotent producers
- ✅ Transactional producers
- ✅ Keyed vs non-keyed messages
- ✅ Custom partitioners
- ✅ Batching and compression

### Consumer Patterns
- ✅ Consumer groups with parallel processing
- ✅ Manual vs automatic offset commits
- ✅ Exactly-once, at-least-once, at-most-once semantics

### Failure Handling & Resilience
- ✅ Retry mechanisms with exponential backoff
- ✅ Dead Letter Topics (DLT)
- ✅ Poison pill message handling
- ✅ Circuit breaker patterns

### Advanced Patterns
- ✅ **Outbox Pattern** - Solving dual-write problems
- ✅ **Saga Pattern** - Distributed transactions
- ✅ **Event Choreography** - Service coordination
- ✅ **Event Sourcing** - Inventory management

### Schema Management
- ✅ Avro serialization
- ✅ Schema Registry integration
- ✅ Schema evolution (backward/forward compatibility)

### Stream Processing
- ✅ Kafka Streams fundamentals
- ✅ Stateful transformations
- ✅ Windowed aggregations
- ✅ Real-time analytics

### Testing
- ✅ Integration testing with Testcontainers
- ✅ Embedded Kafka for unit tests

### Monitoring & Observability
- ✅ Consumer lag monitoring
- ✅ Micrometer metrics
- ✅ Spring Actuator health checks
- ✅ Kafdrop UI for Kafka visualization

---

## 🏗️ System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Apache Kafka Cluster                     │
│                    (3 Brokers + Schema Registry)                 │
└─────────────────────────────────────────────────────────────────┘
           │              │              │              │
           ▼              ▼              ▼              ▼
    ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐
    │  Order   │   │ Payment  │   │Inventory │   │Notification│
    │ Service  │──▶│ Service  │──▶│ Service  │   │  Service   │
    │(REST API)│   │(Consumer)│   │(Consumer)│   │ (Consumer) │
    └──────────┘   └──────────┘   └──────────┘   └──────────┘
         │                                              │
         │         ┌──────────────────┐                │
         └────────▶│   Analytics      │◀───────────────┘
                   │    Service       │
                   │(Kafka Streams)   │
                   └──────────────────┘
```

### Event Flow:

1. **Order Service** receives REST request → produces `OrderCreatedEvent`
2. **Payment Service** consumes order → validates payment → produces `PaymentProcessedEvent` or `PaymentFailedEvent`
3. **Inventory Service** consumes payment → updates stock → produces `InventoryReservedEvent`
4. **Notification Service** consumes all events → sends notifications
5. **Analytics Service** processes event streams → generates real-time metrics

---

## 🛠️ Technology Stack

| Component | Technology | Version |
|-----------|-----------|--------|
| Language | Java | 17+ |
| Framework | Spring Boot | 3.2.x |
| Messaging | Apache Kafka | 3.6.x |
| Kafka Client | Spring Kafka | 3.1.x |
| Stream Processing | Kafka Streams | 3.6.x |
| Serialization | Apache Avro | 1.11.x |
| Schema Registry | Confluent | 7.5.x |
| Database | PostgreSQL | 15 |
| Containerization | Docker | Latest |
| Testing | Testcontainers | 1.19.x |
| Monitoring | Micrometer | Latest |
| Kafka UI | Kafdrop | Latest |
| Build Tool | Maven | 3.9.x |

---

## 📦 Microservices Overview

### 1. Order Service (Port 8081)
**Demonstrates:** Producer patterns, Outbox pattern, REST API integration

- REST API for order creation
- Kafka producer with idempotent configuration
- Outbox pattern for reliable event publishing
- PostgreSQL database for order persistence
- Keyed messages for partition ordering

**Key Files:**
- `OrderController.java` - REST endpoints
- `OrderEventProducer.java` - Kafka producer
- `OutboxPublisher.java` - Outbox pattern implementation

### 2. Payment Service (Port 8082)
**Demonstrates:** Consumer patterns, Error handling, DLT, Transactions

- Consumes `OrderCreatedEvent`
- Payment validation logic
- Retry mechanism with exponential backoff
- Dead Letter Topic for failed messages
- Transactional event publishing

**Key Files:**
- `OrderEventConsumer.java` - Kafka consumer
- `PaymentProcessor.java` - Business logic
- `RetryableErrorHandler.java` - Error handling

### 3. Inventory Service (Port 8083)
**Demonstrates:** Exactly-once semantics, Event sourcing, Saga pattern

- Consumes `PaymentProcessedEvent`
- Stock management with event sourcing
- Exactly-once delivery guarantees
- Saga pattern participation
- Compensating transactions

**Key Files:**
- `InventoryEventConsumer.java` - Kafka consumer
- `StockManager.java` - Inventory logic
- `InventoryEventStore.java` - Event sourcing

### 4. Notification Service (Port 8084)
**Demonstrates:** Multiple consumer groups, Fan-out pattern, Parallel consumers

- Consumes events from multiple topics
- Multiple consumer groups for different channels
- Email, SMS, and Push notification simulation
- At-most-once delivery for non-critical notifications

**Key Files:**
- `MultiTopicConsumer.java` - Multiple topic consumption
- `NotificationDispatcher.java` - Channel routing

### 5. Analytics Service (Port 8085)
**Demonstrates:** Kafka Streams, Stateful processing, Windowed aggregations

- Real-time stream processing
- Windowed aggregations (orders per minute, revenue)
- Stateful transformations
- Interactive queries for metrics

**Key Files:**
- `OrderAnalyticsStream.java` - Stream topology
- `MetricsQueryService.java` - Interactive queries
- `OrderMetricsRestController.java` - REST API for metrics

### 6. Kafka Common (Shared Library)
**Demonstrates:** Avro schemas, Schema Registry, Shared models

- Avro event schemas
- Schema Registry configuration
- Shared DTOs and utilities
- Common Kafka configurations

---

## 🚀 Quick Start

### Prerequisites

```bash
# Required
- Java 17 or higher
- Maven 3.9+
- Docker & Docker Compose
- At least 8GB RAM for Docker

# Optional
- IntelliJ IDEA or VS Code
- Postman or curl for API testing
```

### Step 1: Start Kafka Infrastructure

```bash
# Start Kafka cluster, Schema Registry, Kafdrop
docker-compose up -d

# Wait for services to be ready (30-60 seconds)
docker-compose ps

# Verify Kafka is running
docker-compose logs kafka1 | grep "started"
```

**Services Available:**
- Kafka Brokers: `localhost:9092`, `localhost:9093`, `localhost:9094`
- Schema Registry: `http://localhost:8081`
- Kafdrop UI: `http://localhost:9000`
- PostgreSQL: `localhost:5432`

### Step 2: Create Kafka Topics

```bash
# Run topic creation script
./scripts/setup-kafka-topics.sh

# Verify topics created
docker exec -it kafka1 kafka-topics --bootstrap-server localhost:9092 --list
```

### Step 3: Build All Services

```bash
# Build from root directory
mvn clean install

# Or build individual services
cd order-service && mvn clean install
cd payment-service && mvn clean install
# ... etc
```

### Step 4: Start Microservices

**Option A: Run all services in separate terminals**

```bash
# Terminal 1 - Order Service
cd order-service && mvn spring-boot:run

# Terminal 2 - Payment Service
cd payment-service && mvn spring-boot:run

# Terminal 3 - Inventory Service
cd inventory-service && mvn spring-boot:run

# Terminal 4 - Notification Service
cd notification-service && mvn spring-boot:run

# Terminal 5 - Analytics Service
cd analytics-service && mvn spring-boot:run
```

**Option B: Use the startup script**

```bash
./scripts/start-all-services.sh
```

### Step 5: Test the System

```bash
# Create an order via REST API
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-001",
    "items": [
      {"productId": "PROD-001", "quantity": 2, "price": 29.99}
    ],
    "totalAmount": 59.98
  }'

# View Kafka messages in Kafdrop
open http://localhost:9000

# Check analytics metrics
curl http://localhost:8085/api/metrics/orders-per-minute

# Monitor consumer lag
./scripts/monitor-consumer-lag.sh
```

---

## 📚 Documentation Structure

Comprehensive documentation for every component:

```
docs/
├── getting-started/
│   ├── prerequisites.md
│   ├── installation.md
│   └── first-order.md
├── architecture/
│   ├── system-overview.md
│   ├── event-flows.md
│   ├── saga-pattern.md
│   └── outbox-pattern.md
├── kafka-concepts/
│   ├── producers.md
│   ├── consumers.md
│   ├── partitions-and-ordering.md
│   ├── delivery-guarantees.md
│   ├── error-handling.md
│   └── kafka-streams.md
├── services/
│   ├── order-service.md
│   ├── payment-service.md
│   ├── inventory-service.md
│   ├── notification-service.md
│   └── analytics-service.md
└── deployment/
    ├── local-development.md
    ├── aws-msk.md
    └── confluent-cloud.md
```

**Every Java file includes inline documentation reference:**

```java
// Documentation: docs/services/order-service/order-event-producer.md
public class OrderEventProducer {
    // Implementation...
}
```

---

## 🧪 Testing

### Run Unit Tests

```bash
mvn test
```

### Run Integration Tests (with Testcontainers)

```bash
mvn verify

# Run specific test
mvn test -Dtest=OrderServiceIntegrationTest
```

### Manual Testing Scenarios

1. **Happy Path**: Order → Payment → Inventory → Notification
2. **Payment Failure**: Test retry mechanism and DLT
3. **Inventory Shortage**: Test compensating transactions
4. **Broker Failure**: Stop a Kafka broker and observe rebalancing
5. **Consumer Lag**: Generate high load and monitor lag

---

## 📊 Monitoring

### Kafdrop (Kafka UI)
- URL: `http://localhost:9000`
- View topics, partitions, messages
- Monitor consumer groups and lag

### Spring Actuator Endpoints

```bash
# Health check
curl http://localhost:8081/actuator/health

# Metrics
curl http://localhost:8081/actuator/metrics

# Kafka metrics
curl http://localhost:8081/actuator/metrics/kafka.producer.record.send.total
```

### Consumer Lag Monitoring

```bash
./scripts/monitor-consumer-lag.sh
```

---

## 🎯 Learning Path

Recommended order to explore the project:

1. **Start Here**: Read `docs/getting-started/system-overview.md`
2. **Kafka Basics**: Explore `docs/kafka-concepts/producers.md`
3. **Order Service**: Study producer implementation
4. **Payment Service**: Understand consumer patterns and error handling
5. **Inventory Service**: Learn exactly-once semantics
6. **Analytics Service**: Explore Kafka Streams
7. **Advanced Patterns**: Study Outbox and Saga patterns
8. **Testing**: Review integration tests
9. **Production**: Read deployment documentation

---

## 🔧 Configuration Reference

### Kafka Broker Configuration

```yaml
# Key broker settings
num.partitions: 3
default.replication.factor: 2
min.insync.replicas: 2
log.retention.hours: 168
```

### Producer Configuration

```properties
# Reliability settings
acks=all
retries=3
max.in.flight.requests.per.connection=5
enable.idempotence=true
```

### Consumer Configuration

```properties
# Consumer settings
enable.auto.commit=false
auto.offset.reset=earliest
max.poll.records=500
session.timeout.ms=30000
```

---

## 🌐 Cloud Deployment

This project can be deployed to:

### AWS MSK (Managed Streaming for Kafka)
- See `docs/deployment/aws-msk.md`
- Terraform scripts included

### Confluent Cloud
- See `docs/deployment/confluent-cloud.md`
- Environment-specific configurations

### Kubernetes
- Helm charts available in `/k8s` directory
- Strimzi Kafka operator configuration

---

## 🐛 Troubleshooting

### Common Issues

**Kafka broker not starting:**
```bash
docker-compose down -v
docker-compose up -d
```

**Consumer lag increasing:**
- Check consumer logs for errors
- Increase consumer instances
- Optimize message processing

**Schema Registry errors:**
- Verify Schema Registry is running
- Check schema compatibility mode

**Service can't connect to Kafka:**
- Verify `bootstrap.servers` configuration
- Check Docker network connectivity

---

## 📝 Key Learnings

After completing this project, you will understand:

✅ How to architect production-grade event-driven systems  
✅ Kafka internals: partitions, replication, consumer groups  
✅ Producer and consumer best practices  
✅ Error handling and resilience patterns  
✅ Exactly-once and transactional semantics  
✅ Schema evolution strategies  
✅ Stream processing with Kafka Streams  
✅ Testing distributed systems  
✅ Monitoring and troubleshooting Kafka applications  
✅ Deployment to cloud Kafka services  

---

## 🤝 Contributing

This is a learning project. Feel free to:
- Add new event types
- Implement additional services
- Enhance monitoring
- Improve documentation

---

## 📖 Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring Kafka Reference](https://spring.io/projects/spring-kafka)
- [Kafka Streams Documentation](https://kafka.apache.org/documentation/streams/)
- [Confluent Developer Portal](https://developer.confluent.io/)

---

## 📄 License

MIT License - Free to use for learning purposes

---

**Happy Learning! 🚀**

Built with ❤️ for Java developers learning Apache Kafka

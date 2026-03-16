# System Architecture Overview

## Introduction

This document provides a comprehensive overview of the **Kafka Order Management System** architecture, explaining how event-driven microservices work together to process orders in a distributed, fault-tolerant manner.

---

## High-Level Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                                                                   │
│                        CLIENT LAYER                               │
│                  (REST API, Mobile App, Web)                     │
│                                                                   │
└──────────────────────────────────────────────────────────────────┘
                                  │
                                  │ HTTP/REST
                                  ▼
┌──────────────────────────────────────────────────────────────────┐
│                                                                   │
│                     APPLICATION LAYER                            │
│              (Event-Driven Microservices)                        │
│                                                                   │
│  ┌────────────┐    ┌────────────┐    ┌────────────┐          │
│  │   Order    │    │  Payment   │    │ Inventory  │          │
│  │  Service   │───>│  Service   │───>│  Service   │          │
│  │  (8081)    │    │  (8082)    │    │  (8083)    │          │
│  └────────────┘    └────────────┘    └────────────┘          │
│       │                │                 │                  │
│       │                │                 │                  │
│  ┌────────────────────────────────────────────────────┐  │
│  │                                                  │  │
│  │  ┌────────────┐         ┌────────────┐    │  │
│  │  │Notification│         │ Analytics  │    │  │
│  └─>│  Service   │      ┌─>│  Service   │<───┘  │
│     │  (8084)    │      │  │  (8085)    │       │
│     └────────────┘      │  └────────────┘       │
│                          │                      │
└──────────────────────────────────────────────────────────────────┘
                          │
                          │ Kafka Protocol
                          ▼
┌──────────────────────────────────────────────────────────────────┐
│                                                                   │
│                      EVENT STREAMING LAYER                       │
│                     (Apache Kafka Cluster)                       │
│                                                                   │
│    ┌─────────┐       ┌─────────┐       ┌─────────┐      │
│    │ Broker 1 │       │ Broker 2 │       │ Broker 3 │      │
│    │ (9092)   │       │ (9093)   │       │ (9094)   │      │
│    └─────────┘       └─────────┘       └─────────┘      │
│                                                                   │
│              ┌─────────────────────────┐               │
│              │   Schema Registry     │               │
│              │   (Avro Schemas)      │               │
│              └─────────────────────────┘               │
│                                                                   │
└──────────────────────────────────────────────────────────────────┘
                          │
                          │ JDBC
                          ▼
┌──────────────────────────────────────────────────────────────────┐
│                                                                   │
│                        DATA LAYER                                │
│                      (PostgreSQL)                                │
│                                                                   │
│     Orders  |  Payments  |  Inventory  |  Outbox Events         │
│                                                                   │
└──────────────────────────────────────────────────────────────────┘
```

---

## Microservices Detailed View

### 1. Order Service

**Purpose**: Entry point for order creation

**Technology**: Spring Boot + JPA + Kafka Producer

**Responsibilities**:
- Expose REST API for order creation
- Validate order data
- Save order to PostgreSQL
- Publish `OrderCreatedEvent` to Kafka
- Implement Outbox Pattern for reliability

**Kafka Concepts Demonstrated**:
- Producer configuration (acks=all, idempotence)
- Message keys for partitioning
- Avro serialization
- Outbox pattern for atomicity

**Database Tables**:
- `orders` - Order records
- `order_items` - Line items
- `outbox_events` - Unpublished events

### 2. Payment Service

**Purpose**: Process payments for orders

**Technology**: Spring Boot + JPA + Kafka Consumer + Producer

**Responsibilities**:
- Consume `OrderCreatedEvent`
- Validate payment (simulated)
- Process payment transaction
- Publish `PaymentProcessedEvent` or `PaymentFailedEvent`
- Handle retries and dead letter topics

**Kafka Concepts Demonstrated**:
- Consumer groups
- Manual offset commits
- Error handling and DLT
- Retry mechanisms
- Idempotent consumption
- Consumer concurrency

**Database Tables**:
- `payments` - Payment records

### 3. Inventory Service

**Purpose**: Manage product inventory

**Technology**: Spring Boot + JPA + Kafka Consumer + Producer

**Responsibilities**:
- Consume `PaymentProcessedEvent`
- Reserve inventory for order
- Update stock levels
- Publish `InventoryReservedEvent`
- Implement exactly-once semantics
- Event sourcing for inventory changes

**Kafka Concepts Demonstrated**:
- Exactly-once semantics
- Transactional consumers
- Event sourcing pattern
- Saga pattern participation

**Database Tables**:
- `inventory` - Current stock levels
- `inventory_events` - Event store

### 4. Notification Service

**Purpose**: Send notifications to customers

**Technology**: Spring Boot + Kafka Consumer

**Responsibilities**:
- Consume events from multiple topics
- Route notifications to appropriate channels
- Simulate email/SMS sending
- Multiple consumer groups for fan-out

**Kafka Concepts Demonstrated**:
- Multiple topic consumption
- Multiple consumer groups (fan-out)
- At-most-once delivery
- Parallel consumers

**Database Tables**: None (stateless)

### 5. Analytics Service

**Purpose**: Real-time analytics and metrics

**Technology**: Spring Boot + Kafka Streams

**Responsibilities**:
- Process event streams in real-time
- Calculate aggregates (orders/min, revenue)
- Windowed computations
- Expose metrics via REST API

**Kafka Concepts Demonstrated**:
- Kafka Streams DSL
- Stateful stream processing
- Windowing (tumbling, sliding)
- Aggregations
- Interactive queries
- State stores (RocksDB)

**Database Tables**: None (uses Kafka state stores)

---

## Event Flow Diagram

### Happy Path: Successful Order

```
   Client          Order Service      Payment Service    Inventory Service   Notification Service
     |                   |                    |                   |                    |
     |──POST /orders──>|                    |                   |                    |
     |                   |                    |                   |                    |
     |                   |--Save Order-->DB   |                   |                    |
     |                   |                    |                   |                    |
     |                   |--Save Outbox-->DB  |                   |                    |
     |                   |                    |                   |                    |
     |<--201 Created-----|                    |                   |                    |
     |                   |                    |                   |                    |
     |                   |--Publish---------->|                   |                    |
     |                   | OrderCreatedEvent  |                   |                    |
     |                   |                    |                   |                    |
     |                   |                    |--Consume Event    |                    |
     |                   |                    |                   |                    |
     |                   |                    |--Process Payment  |                    |
     |                   |                    |                   |                    |
     |                   |                    |--Save Payment->DB |                    |
     |                   |                    |                   |                    |
     |                   |                    |--Commit Offset    |                    |
     |                   |                    |                   |                    |
     |                   |                    |--Publish--------->|                   |
     |                   |                    |PaymentProcessed   |                   |
     |                   |                    |                   |                   |
     |                   |                    |                   |--Consume Event    |
     |                   |                    |                   |                   |
     |                   |                    |                   |--Reserve Stock    |
     |                   |                    |                   |                   |
     |                   |                    |                   |--Update DB        |
     |                   |                    |                   |                   |
     |                   |                    |                   |--Publish--------->|
     |                   |                    |                   |InventoryReserved  |
     |                   |                    |                   |                   |
     |                   |                    |                   |                   |--Consume
     |                   |                    |                   |                   |
     |                   |                    |                   |                   |--Send Email
     |                   |                    |                   |                   |
```

### Failure Path: Payment Failed

```
   Order Service      Payment Service      Dead Letter Topic    Notification Service
        |                   |                      |                    |
        |--Publish---------->|                      |                    |
        | OrderCreatedEvent  |                      |                    |
        |                    |                      |                    |
        |                    |--Consume Event       |                    |
        |                    |                      |                    |
        |                    |--Process Payment     |                    |
        |                    |   (FAILS)            |                    |
        |                    |                      |                    |
        |                    |--Retry #1 (FAILS)    |                    |
        |                    |                      |                    |
        |                    |--Retry #2 (FAILS)    |                    |
        |                    |                      |                    |
        |                    |--Retry #3 (FAILS)    |                    |
        |                    |                      |                    |
        |                    |--Move to DLT-------->|                    |
        |                    |                      |                    |
        |                    |--Commit Offset       |                    |
        |                    |                      |                    |
        |                    |--Publish PaymentFailed----------------->  |
        |                    |                      |                    |
        |                    |                      |                    |--Send Notification
        |                    |                      |                    |
```

---

## Data Flow

### Kafka Topics and Partitioning

**Topic: order.created**
```
Partition 0: [ORD-001] [ORD-004] [ORD-007] ...
Partition 1: [ORD-002] [ORD-005] [ORD-008] ...
Partition 2: [ORD-003] [ORD-006] [ORD-009] ...
```

**Partitioning Strategy**: Hash of order ID (message key)
- Same order always goes to same partition
- Ensures ordering for events of same order

**Consumer Group: payment-order-processor-group**
```
Consumer Instance 1 → reads Partition 0
Consumer Instance 2 → reads Partition 1
Consumer Instance 3 → reads Partition 2
```

---

## Design Patterns

### 1. Outbox Pattern

**Problem**: Dual-write problem - atomically save to DB and publish to Kafka

**Solution**:
1. Save business entity and outbox event in same transaction
2. Separate process polls outbox table
3. Publishes events to Kafka
4. Marks as processed on success

**Implementation**: See `order-service/OutboxPublisher.java`

### 2. Saga Pattern

**Problem**: Distributed transactions across microservices

**Solution**: Event choreography
1. Order created → triggers payment
2. Payment processed → triggers inventory
3. Inventory reserved → order complete
4. Any failure → compensating actions

**Implementation**: Implicit in event flow

### 3. Event Sourcing

**Problem**: Need full audit trail of changes

**Solution**: Store all state changes as events
- Every inventory change is an event
- Current state = replay all events
- Complete audit trail

**Implementation**: See `inventory-service/InventoryEventStore`

### 4. Dead Letter Topic (DLT)

**Problem**: Poison pill messages block consumer

**Solution**:
- Retry failed messages with backoff
- After max retries, move to DLT
- Monitor DLT for manual intervention

**Implementation**: See `payment-service/ErrorHandler`

---

## Scaling Considerations

### Horizontal Scaling

**Add more consumer instances**:
```bash
# Start multiple payment-service instances
java -jar payment-service.jar --server.port=8082
java -jar payment-service.jar --server.port=8092
java -jar payment-service.jar --server.port=8102
```

Kafka automatically rebalances partitions among consumers.

**Optimal Consumer Count = Number of Partitions**
- 3 partitions → 3 consumers maximum benefit
- More consumers than partitions → some idle

### Partition Scaling

**Increase partitions for higher throughput**:
```bash
kafka-topics --alter --topic order.created --partitions 6
```

**Trade-offs**:
- More partitions = more parallelism
- But more overhead and longer rebalancing

### Broker Scaling

**Add more brokers for higher capacity**:
```yaml
# docker-compose.yml
kafka4:
  image: confluentinc/cp-kafka:7.5.3
  # ... configuration
```

---

## Fault Tolerance

### Broker Failure

**Scenario**: Broker 2 crashes

**What happens**:
1. Partitions with leader on Broker 2 elect new leader
2. Producers/consumers failover to other brokers
3. System continues operating
4. When Broker 2 returns, it catches up

**Protection**: Replication factor = 2

### Consumer Failure

**Scenario**: Payment service crashes

**What happens**:
1. Kafka detects consumer heartbeat timeout
2. Triggers rebalancing
3. Other consumers take over partitions
4. Processing continues
5. Offsets preserved - no message loss

**Protection**: Consumer groups + offset management

### Producer Failure

**Scenario**: Order service crashes after DB save but before Kafka publish

**What happens**:
1. Outbox event remains unprocessed
2. Outbox publisher retries on restart
3. Event eventually published
4. No lost events

**Protection**: Outbox pattern

---

## Monitoring Points

### Key Metrics

1. **Consumer Lag**
   - Lag per partition
   - Lag per consumer group
   - Alert if lag > threshold

2. **Throughput**
   - Messages/second per topic
   - Bytes/second
   - Request rate

3. **Error Rates**
   - Failed message processing
   - Deserialization errors
   - DLT message rate

4. **Latency**
   - End-to-end order processing time
   - Per-service processing time
   - Kafka produce/consume latency

5. **Resource Usage**
   - CPU per broker
   - Disk usage
   - Network I/O
   - JVM heap

### Monitoring Tools

- **Kafdrop**: Web UI for Kafka
- **Spring Actuator**: Service health and metrics
- **Micrometer**: Metrics collection
- **Prometheus** (optional): Metrics storage
- **Grafana** (optional): Dashboards

---

## Security Considerations

### Production Enhancements

1. **Kafka Security**
   - Enable SSL/TLS encryption
   - SASL authentication
   - ACLs for topic access

2. **Service Security**
   - JWT authentication
   - API rate limiting
   - Input validation

3. **Database Security**
   - Encrypted connections
   - Principle of least privilege
   - Secrets management (Vault)

4. **Network Security**
   - VPC/subnet isolation
   - Firewall rules
   - mTLS between services

---

## Deployment Architecture

### Local Development
```
Docker Compose
├── Kafka Cluster (3 brokers)
├── Schema Registry
├── PostgreSQL
└── Kafdrop

Microservices run locally (Maven/IDE)
```

### Production (Kubernetes)
```
Kubernetes Cluster
├── Kafka (Strimzi Operator)
├── Microservices (Deployments)
│   ├── order-service (3 replicas)
│   ├── payment-service (3 replicas)
│   └── ...
├── PostgreSQL (StatefulSet)
└── Ingress Controller
```

### Cloud Managed Kafka
```
AWS MSK / Confluent Cloud
└── Fully managed Kafka

Microservices on:
- AWS ECS/Fargate
- GCP Cloud Run
- Azure Container Instances
```

---

## Next Steps

To deep dive into specific areas:

1. **Kafka Concepts**: Read `docs/kafka-concepts/`
2. **Service Details**: Read `docs/services/`
3. **Deployment**: Read `docs/deployment/`
4. **Testing**: Run integration tests
5. **Experimentation**: Modify and extend the system

---

**This architecture demonstrates production-grade patterns used by companies like Uber, Netflix, LinkedIn, and Airbnb.**

# Kafka Producers and Consumers - Deep Dive

## Introduction

This document provides an in-depth understanding of Apache Kafka producers and consumers, explaining how they work internally and demonstrating best practices through our Order Management System.

---

## Kafka Producers

### What is a Kafka Producer?

A **Kafka Producer** is an application that publishes (writes) events to Kafka topics.

Think of it like a newspaper publisher sending articles (events) to distribution centers (topics).

### Producer Workflow

```
Application → Producer API → Serializer → Partitioner → Buffer → Network Thread → Broker
```

1. **Application**: Creates event object
2. **Serializer**: Converts object to bytes (Avro, JSON, etc.)
3. **Partitioner**: Determines which partition to send to
4. **Buffer**: Batches messages for efficiency
5. **Network Thread**: Sends batch to broker
6. **Broker**: Writes to log and replicates

### Key Producer Configurations

#### 1. Acknowledgments (acks)

Controls durability guarantees.

```properties
# acks=0: Fire and forget
# - Fastest, but risk of data loss
# - Use for: metrics, logs (non-critical data)
acks=0

# acks=1: Leader acknowledgment
# - Leader writes to log before responding
# - Risk: data loss if leader fails before replication
# - Good balance for most use cases
acks=1

# acks=all (or -1): All in-sync replicas
# - Highest durability
# - Slower, but no data loss
# - Use for: financial transactions, critical data
acks=all  # RECOMMENDED for production
```

**Our Configuration** (order-service):
```properties
spring.kafka.producer.acks=all
```

#### 2. Idempotence

Prevents duplicate messages on retry.

```properties
# Without idempotence:
# Producer sends message → network error → retry → duplicate!

# With idempotence:
# Kafka assigns sequence number
# Duplicates detected and ignored
enable.idempotence=true  # MUST HAVE for production
```

**How it works**:
- Producer ID (PID) assigned
- Sequence number per partition
- Broker tracks (PID, Partition, SeqNum)
- Duplicates rejected

**Our Configuration**:
```properties
spring.kafka.producer.properties.enable.idempotence=true
```

#### 3. Retries

Automatic retry on transient failures.

```properties
# Number of retry attempts
retries=3

# Backoff between retries
retry.backoff.ms=100
```

**With idempotence, retries are safe** - no duplicates!

#### 4. Max In-Flight Requests

Number of unacknowledged requests per connection.

```properties
# Without idempotence: max.in.flight.requests.per.connection=1
# - Ensures ordering but low throughput

# With idempotence: can be 5
# - High throughput AND ordering guaranteed
max.in.flight.requests.per.connection=5
```

#### 5. Compression

Reduces network bandwidth.

```properties
# Options: none, gzip, snappy, lz4, zstd
# snappy: good balance of speed and compression
compression.type=snappy
```

**Trade-off**: CPU vs Network

#### 6. Batching

Groups messages for efficiency.

```properties
# Wait up to 10ms to batch messages
linger.ms=10

# Max batch size in bytes
batch.size=16384  # 16 KB
```

**Effect**: Higher throughput, slightly higher latency

### Message Keys

**Purpose**: Determine partition and ensure ordering.

```java
// Without key - round-robin distribution
kafkaTemplate.send(topic, event);

// With key - same key → same partition
kafkaTemplate.send(topic, orderId, event);
```

**Our Implementation** (OrderEventProducer.java):
```java
// All events for same orderId go to same partition
// Maintains ordering per order
kafkaTemplate.send(KafkaTopics.ORDER_CREATED, order.getId(), event);
```

**Partitioning Algorithm**:
```
partition = hash(key) % num_partitions
```

### Producer Code Example

```java
// Demonstration: docs/services/order-service/order-event-producer.md

@Component
public class OrderEventProducer {
    
    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    public CompletableFuture<SendResult<String, Object>> publishEvent(Order order) {
        // Build Avro event
        OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
                .setOrderId(order.getId())
                .setCustomerId(order.getCustomerId())
                .setTotalAmount(order.getTotalAmount().doubleValue())
                .setTimestamp(Instant.now().toEpochMilli())
                .build();
        
        // Send with key for partitioning
        CompletableFuture<SendResult<String, Object>> future = 
                kafkaTemplate.send(KafkaTopics.ORDER_CREATED, order.getId(), event);
        
        // Add callback
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("Message sent: partition={}, offset={}", 
                         metadata.partition(), metadata.offset());
            } else {
                log.error("Failed to send message", ex);
            }
        });
        
        return future;
    }
}
```

---

## Kafka Consumers

### What is a Kafka Consumer?

A **Kafka Consumer** reads events from Kafka topics.

Think of it like a newspaper reader subscribing to specific topics and reading articles.

### Consumer Workflow

```
Broker → Network → Deserializer → Application
         ↓
      Offset Management
```

1. **Poll**: Consumer requests messages from broker
2. **Fetch**: Broker returns batch of messages
3. **Deserialize**: Convert bytes to objects
4. **Process**: Application logic
5. **Commit**: Store offset (checkpoint)

### Consumer Groups

**Critical Concept**: Enable parallel processing and load balancing.

```
Topic: order.created (3 partitions)
Consumer Group: payment-order-processor-group (3 consumers)

Partition 0 → Consumer 1
Partition 1 → Consumer 2
Partition 2 → Consumer 3
```

**Rules**:
- Each partition consumed by ONE consumer in group
- One consumer can handle multiple partitions
- Rebalancing when consumers join/leave

**Multiple Consumer Groups**:

```
Topic: order.created

Consumer Group A (Payment Service)
├─ Consumer A1 → Partition 0, 1
└─ Consumer A2 → Partition 2

Consumer Group B (Analytics Service)
├─ Consumer B1 → Partition 0
├─ Consumer B2 → Partition 1
└─ Consumer B3 → Partition 2
```

Each group independently tracks offsets.

### Offset Management

**Offset**: Position in partition (0, 1, 2, ...)

**Commit Strategies**:

#### 1. Auto-Commit (NOT RECOMMENDED)

```properties
enable.auto.commit=true
auto.commit.interval.ms=5000
```

**Problem**: Risk of data loss or duplicates

```
Poll messages → Processing starts → Auto-commit (5s) → Crash!
→ Messages lost (committed but not processed)
```

#### 2. Manual Commit (RECOMMENDED)

```properties
enable.auto.commit=false
```

```java
@KafkaListener(topics = "order.created")
public void consume(OrderCreatedEvent event, Acknowledgment ack) {
    try {
        // Process message
        processPayment(event);
        
        // ONLY commit if processing succeeded
        ack.acknowledge();
    } catch (Exception e) {
        // Don't commit - message will be redelivered
        log.error("Processing failed", e);
        throw e;
    }
}
```

**Guarantees**:
- At-least-once delivery
- No data loss
- Possible duplicates (handle with idempotency)

### Delivery Semantics

#### At-Most-Once

```
Poll → Process → Commit (auto)
```

**If crash during processing**: Message lost  
**Use case**: Logs, metrics (non-critical)

#### At-Least-Once

```
Poll → Process → Commit (manual)
```

**If crash before commit**: Message redelivered  
**Use case**: Most applications (with idempotency)  
**Our approach**: Payment Service

#### Exactly-Once

```
Poll → Process + Commit (transaction)
```

**Requires**:
- Transactional consumers
- Idempotent processing
- Read-process-write pattern

**Use case**: Financial transactions  
**Our approach**: Inventory Service

### Consumer Configurations

#### 1. Group ID

```properties
# Consumer group identifier
spring.kafka.consumer.group-id=payment-order-processor-group
```

#### 2. Auto Offset Reset

```properties
# What to do when no committed offset exists

# earliest: Read from beginning of topic
auto.offset.reset=earliest

# latest: Read only new messages
auto.offset.reset=latest

# none: Throw exception
auto.offset.reset=none
```

#### 3. Max Poll Records

```properties
# Number of messages per poll
max.poll.records=500
```

**Trade-off**: Throughput vs Processing time

#### 4. Session Timeout

```properties
# Max time between heartbeats
session.timeout.ms=30000  # 30 seconds

# Heartbeat frequency
heartbeat.interval.ms=10000  # 10 seconds
```

**If session timeout exceeded**: Consumer kicked out, rebalancing triggered

#### 5. Fetch Settings

```properties
# Minimum bytes to fetch
fetch.min.bytes=1

# Max wait time for fetch.min.bytes
fetch.max.wait.ms=500
```

### Consumer Code Example

```java
// Documentation: docs/services/payment-service/order-consumer.md

@Component
public class OrderEventConsumer {
    
    private final PaymentProcessor paymentProcessor;
    
    @KafkaListener(
        topics = KafkaTopics.ORDER_CREATED,
        groupId = ConsumerGroups.PAYMENT_ORDER_PROCESSOR
    )
    public void consume(
            @Payload OrderCreatedEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        log.info("Received event: orderId={}, partition={}, offset={}", 
                 event.getOrderId(), partition, offset);
        
        try {
            // Idempotent processing
            paymentProcessor.processPayment(event);
            
            // Manual commit
            acknowledgment.acknowledge();
            
            log.info("Successfully processed and committed");
            
        } catch (Exception e) {
            log.error("Processing failed", e);
            // Don't commit - will be retried
            throw e;
        }
    }
}
```

### Idempotent Consumption

**Problem**: At-least-once delivery can cause duplicates

**Solution**: Make processing idempotent

```java
@Transactional
public void processPayment(OrderCreatedEvent event) {
    String orderId = event.getOrderId().toString();
    
    // IDEMPOTENCY CHECK
    Optional<Payment> existing = paymentRepository.findByOrderId(orderId);
    if (existing.isPresent()) {
        log.warn("Payment already processed: {}", orderId);
        return;  // Safe to skip
    }
    
    // Process payment...
    Payment payment = new Payment(orderId, event.getTotalAmount());
    paymentRepository.save(payment);
    
    // Publish success event...
}
```

**Key**: Check if already processed before doing work

---

## Rebalancing

### What is Rebalancing?

**Rebalancing**: Redistributing partitions among consumers when group membership changes.

### When Does Rebalancing Occur?

1. Consumer joins group
2. Consumer leaves group
3. Consumer heartbeat timeout
4. New partitions added to topic

### Rebalancing Process

```
Initial State:
Consumer 1 → Partitions 0, 1
Consumer 2 → Partition 2

Consumer 3 joins:

Rebalancing starts
All consumers stop processing
Partitions reassigned:
Consumer 1 → Partition 0
Consumer 2 → Partition 1
Consumer 3 → Partition 2

Resume processing
```

### Impact

**During rebalancing**:
- All consumers in group stop processing
- Latency spike
- Consumer lag increases

**Minimize rebalancing**:
- Stable consumer instances
- Appropriate session timeout
- Handle exceptions properly (don't crash)

---

## Monitoring Producers and Consumers

### Producer Metrics

```bash
# Spring Actuator endpoint
curl http://localhost:8081/actuator/metrics/kafka.producer.record.send.total

# Response
{
  "name": "kafka.producer.record.send.total",
  "measurements": [
    {
      "statistic": "COUNT",
      "value": 1250
    }
  ]
}
```

**Key Metrics**:
- `record-send-total`: Messages sent
- `record-error-total`: Failed sends
- `record-retry-total`: Retries
- `request-latency-avg`: Average latency

### Consumer Metrics

```bash
# Consumer lag
./scripts/monitor-consumer-lag.sh

# Spring Actuator
curl http://localhost:8082/actuator/metrics/kafka.consumer.records.consumed.total
```

**Key Metrics**:
- `records-consumed-total`: Messages consumed
- `records-lag`: Consumer lag
- `commit-latency-avg`: Commit latency
- `fetch-latency-avg`: Fetch latency

---

## Best Practices

### Producers

✅ **Enable idempotence**
```properties
enable.idempotence=true
```

✅ **Use acks=all for critical data**
```properties
acks=all
```

✅ **Set appropriate retries**
```properties
retries=3
```

✅ **Use message keys for ordering**
```java
kafkaTemplate.send(topic, key, event);
```

✅ **Handle send failures**
```java
future.whenComplete((result, ex) -> {
    if (ex != null) {
        // Log, alert, or save for retry
    }
});
```

✅ **Use Avro for schema evolution**

### Consumers

✅ **Use manual commits**
```properties
enable.auto.commit=false
```

✅ **Make processing idempotent**
```java
if (alreadyProcessed(eventId)) return;
```

✅ **Handle exceptions properly**
```java
try {
    process(event);
    ack.acknowledge();
} catch (Exception e) {
    // Don't commit - retry
    throw e;
}
```

✅ **Monitor consumer lag**
```bash
./scripts/monitor-consumer-lag.sh
```

✅ **Set appropriate concurrency**
```properties
spring.kafka.listener.concurrency=3
```

✅ **Use consumer groups for scaling**

---

## Common Pitfalls

### Producer Pitfalls

❌ **Not enabling idempotence**
→ Risk of duplicates on retry

❌ **Using acks=0 for critical data**
→ Risk of data loss

❌ **Ignoring send failures**
→ Silent data loss

❌ **Not using keys**
→ Loss of ordering guarantees

### Consumer Pitfalls

❌ **Using auto-commit**
→ Risk of data loss or duplicates

❌ **Not making processing idempotent**
→ Duplicates cause issues

❌ **Long processing in listener**
→ Rebalancing, session timeouts

❌ **Not monitoring consumer lag**
→ Unnoticed performance degradation

---

## Advanced Topics

### Transactional Producers

For exactly-once semantics across produce and consume.

```properties
spring.kafka.producer.transaction-id-prefix=payment-tx-
```

```java
@Transactional
public void processAndPublish(Event input) {
    // Process
    // Produce output
    // Both atomic
}
```

### Custom Partitioners

For advanced partitioning logic.

```java
public class CustomPartitioner implements Partitioner {
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                        Object value, byte[] valueBytes, Cluster cluster) {
        // Custom logic
        return partitionNumber;
    }
}
```

### Consumer Interceptors

For cross-cutting concerns (logging, monitoring).

```java
public class MetricsInterceptor implements ConsumerInterceptor<String, Object> {
    @Override
    public ConsumerRecords<String, Object> onConsume(ConsumerRecords<String, Object> records) {
        // Log, collect metrics, etc.
        return records;
    }
}
```

---

## Testing

### Testing Producers

```java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"order.created"})
class OrderEventProducerTest {
    
    @Test
    void shouldPublishOrderEvent() {
        // Given
        Order order = createTestOrder();
        
        // When
        producer.publishOrderCreatedEvent(order);
        
        // Then
        // Verify message in Kafka
    }
}
```

### Testing Consumers

```java
@SpringBootTest
@EmbeddedKafka
class OrderEventConsumerTest {
    
    @Test
    void shouldConsumeOrderEvent() {
        // Given
        OrderCreatedEvent event = createTestEvent();
        
        // When
        kafkaTemplate.send("order.created", event);
        
        // Then
        // Verify processing occurred
        await().until(() -> paymentRepository.count() == 1);
    }
}
```

---

## Summary

**Producers**:
- Publish events to Kafka topics
- Configure for reliability (acks, idempotence, retries)
- Use keys for partitioning and ordering
- Monitor for failures

**Consumers**:
- Subscribe to topics via consumer groups
- Manual offset commits for reliability
- Idempotent processing for at-least-once
- Monitor consumer lag

**Together**: Enable scalable, fault-tolerant event-driven architecture

---

**Next**: Explore Kafka Streams in `docs/kafka-concepts/kafka-streams.md`

# Kafka Ordering Guarantees - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [Per-Partition Ordering](#per-partition-ordering)
3. [Why No Global Ordering](#why-no-global-ordering)
4. [Ordering with Keys](#ordering-with-keys)
5. [Ordering with Retries](#ordering-with-retries)
6. [Idempotent Producer and Ordering](#idempotent-producer-and-ordering)
7. [Consumer-Side Ordering](#consumer-side-ordering)
8. [Global Ordering Patterns](#global-ordering-patterns)
9. [Causal Ordering](#causal-ordering)
10. [Spring Boot Ordering Patterns](#spring-boot-ordering-patterns)
11. [Common Mistakes](#common-mistakes)
12. [Interview Questions](#interview-questions)

---

## Introduction

Ordering is one of the most misunderstood aspects of Kafka. Kafka provides strong per-partition ordering but no global ordering across partitions. Understanding this distinction is critical for designing correct event-driven systems.

### Learning Objectives
- Understand Kafka's ordering guarantees and limitations
- Implement ordered processing for real-world scenarios
- Handle ordering challenges with retries and failures
- Design systems that correctly leverage per-partition ordering

---

## Per-Partition Ordering

### The Fundamental Guarantee

```
Kafka's Ordering Guarantee:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Within a SINGLE partition, messages are:                 │
│  1. Written in the order they arrive at the broker        │
│  2. Assigned sequential offsets (0, 1, 2, 3, ...)         │
│  3. Read in the order they were written                   │
│  4. NEVER reordered                                       │
│                                                           │
│  Partition 0:                                             │
│  ┌───┬───┬───┬───┬───┬───┐                               │
│  │ A │ B │ C │ D │ E │ F │ → Read order: A, B, C, D, E, F│
│  └───┴───┴───┴───┴───┴───┘                               │
│  offset: 0  1  2  3  4  5                                 │
│                                                           │
│  This is an ABSOLUTE guarantee.                           │
│  If A was written before B, A will always be read before B│
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Why No Global Ordering

```
Topic with 3 partitions - NO global ordering:

Producer sends in order: msg1, msg2, msg3, msg4, msg5, msg6

Partition 0: [msg1, msg4]       ← msg1 before msg4 ✓
Partition 1: [msg2, msg5]       ← msg2 before msg5 ✓
Partition 2: [msg3, msg6]       ← msg3 before msg6 ✓

Consumer with 3 threads might read:
  Thread A (P0): msg1, msg4
  Thread B (P1): msg2, msg5
  Thread C (P2): msg3, msg6

Actual processing order could be: msg2, msg1, msg3, msg5, msg4, msg6
  Global order is NOT preserved!

Why? Because partitions are independent, parallel streams.
  Cross-partition ordering would require coordination,
  destroying Kafka's scalability advantage.
```

---

## Ordering with Keys

### Same Key = Same Partition = Ordered

```
Order Lifecycle Events (key = orderId):

send(key="ORD-1", value="CREATED")   → Partition 2, offset 0
send(key="ORD-1", value="PAID")      → Partition 2, offset 1
send(key="ORD-1", value="SHIPPED")   → Partition 2, offset 2
send(key="ORD-1", value="DELIVERED") → Partition 2, offset 3

Consumer reads from Partition 2:
  offset 0: ORD-1 CREATED
  offset 1: ORD-1 PAID
  offset 2: ORD-1 SHIPPED
  offset 3: ORD-1 DELIVERED

Order is guaranteed: CREATED → PAID → SHIPPED → DELIVERED
```

### Different Keys = Potentially Different Partitions

```
send(key="ORD-1", value="CREATED")   → Partition 2
send(key="ORD-2", value="CREATED")   → Partition 0
send(key="ORD-1", value="PAID")      → Partition 2
send(key="ORD-2", value="PAID")      → Partition 0

Within ORD-1: CREATED before PAID ✓ (same partition)
Within ORD-2: CREATED before PAID ✓ (same partition)
Between ORD-1 and ORD-2: No ordering guarantee!
  ORD-2:PAID might be processed before ORD-1:CREATED
```

---

## Ordering with Retries

### The Problem

```
Without idempotence, retries can break ordering:

max.in.flight.requests.per.connection = 2 (default: 5)

Timeline:
  t=0: Send batch1 (msgs 0-4)  → In-flight request 1
  t=1: Send batch2 (msgs 5-9)  → In-flight request 2
  t=2: Batch1 FAILS (temporary broker error)
  t=3: Batch2 SUCCEEDS (written to broker)
  t=4: Batch1 retried → SUCCEEDS

Broker log: [5,6,7,8,9, 0,1,2,3,4]
                                ^^^^^^^^^^
                                OUT OF ORDER!
```

### Solution: Idempotent Producer

```
With enable.idempotence=true:

Timeline:
  t=0: Send batch1 (PID=1, seq=0-4)  → In-flight
  t=1: Send batch2 (PID=1, seq=5-9)  → In-flight
  t=2: Batch1 FAILS
  t=3: Batch2 arrives at broker → Broker checks: expected seq=0, got seq=5
       Broker: OutOfOrderSequenceException → Batch2 queued
  t=4: Batch1 retried → seq=0 → Broker accepts
  t=5: Batch2 → seq=5 → Broker accepts

Broker log: [0,1,2,3,4, 5,6,7,8,9]  ← CORRECT ORDER!

The broker enforces sequence ordering even with retries.
Works with max.in.flight up to 5.
```

---

## Idempotent Producer and Ordering

```java
// RECOMMENDED configuration for ordered delivery
@Bean
public ProducerFactory<String, Object> orderedProducerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    
    // Enable idempotence (ensures ordering even with retries)
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    
    // These are automatically set, but showing explicitly:
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
    config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
    
    return new DefaultKafkaProducerFactory<>(config);
}
```

```
Idempotent Ordering Guarantee:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  With enable.idempotence=true:                            │
│                                                           │
│  - Per-partition ordering is ALWAYS maintained             │
│  - Even with up to 5 in-flight requests                   │
│  - Even with infinite retries                             │
│  - Broker rejects out-of-sequence batches                 │
│  - Producer requeues rejected batches in correct order    │
│                                                           │
│  Without idempotence (max.in.flight=1):                   │
│  - Only 1 request in flight at a time                     │
│  - Ordering maintained but throughput significantly lower  │
│  - Only needed for Kafka < 0.11                           │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Consumer-Side Ordering

### Single Consumer Thread

```java
// Simple ordered consumption
@KafkaListener(topics = "orders", groupId = "order-group")
public void processOrder(ConsumerRecord<String, OrderEvent> record) {
    // Messages arrive in partition order
    // Single thread per partition → ordered processing
    orderService.handle(record.value());
}
```

### Multi-Threaded Consumer Ordering

```
Problem with concurrency > 1:

@KafkaListener(topics = "orders", concurrency = "3")
  Thread-1 handles P0, P1
  Thread-2 handles P2, P3
  Thread-3 handles P4, P5

Within each thread: ordering maintained (per-partition)
Between threads: no ordering guarantee

This is fine because:
  - Different partitions = different keys = independent entities
  - ORD-1 events always on same partition → same thread
  - ORD-2 events on different partition → different thread (OK)
```

### Per-Key Ordered Processing with Concurrency

```java
// Pattern: Thread pool per key for ordered processing
@Component
public class OrderedKeyProcessor {
    
    private final Map<String, ExecutorService> keyExecutors = 
        new ConcurrentHashMap<>();

    @KafkaListener(topics = "events", groupId = "event-group")
    public void consume(ConsumerRecord<String, Event> record) {
        String key = record.key();
        
        // Get or create executor for this key
        ExecutorService executor = keyExecutors.computeIfAbsent(key,
            k -> Executors.newSingleThreadExecutor());
        
        // Submit to key-specific executor → ordered per key
        executor.submit(() -> processEvent(record.value()));
    }
    
    private void processEvent(Event event) {
        // Guaranteed: events with same key processed in order
        eventService.handle(event);
    }
}
```

---

## Global Ordering Patterns

### Pattern 1: Single Partition Topic

```
For true global ordering: Use 1 partition

Topic: global-commands (1 partition)
  All messages go to the same partition
  All messages are globally ordered
  
Trade-offs:
  ✓ Global ordering guaranteed
  ✗ Maximum throughput = 1 consumer
  ✗ No parallelism
  ✗ Single point of bottleneck
  
Use for: Configuration changes, system commands, leader election
Do NOT use for: High-throughput data processing
```

### Pattern 2: Sequence Numbers

```java
// Application-level sequence numbers for global ordering
public class SequencedEvent {
    private long globalSequence;  // Monotonically increasing
    private String eventType;
    private Object payload;
    private Instant timestamp;
}

// Producer assigns global sequence
AtomicLong globalSeq = new AtomicLong(0);

public void sendGloballyOrdered(Object event) {
    SequencedEvent sequenced = new SequencedEvent(
        globalSeq.incrementAndGet(), event
    );
    kafkaTemplate.send("events", null, sequenced);
}

// Consumer reorders based on sequence
@Component
public class GlobalOrderConsumer {
    private long expectedSeq = 1;
    private final TreeMap<Long, SequencedEvent> buffer = new TreeMap<>();
    
    @KafkaListener(topics = "events", concurrency = "1")
    public void consume(SequencedEvent event) {
        buffer.put(event.getGlobalSequence(), event);
        
        while (buffer.containsKey(expectedSeq)) {
            SequencedEvent ordered = buffer.remove(expectedSeq);
            processInOrder(ordered);
            expectedSeq++;
        }
    }
}
```

### Pattern 3: Timestamp-Based Ordering

```java
// Use event timestamps for approximate global ordering
@KafkaListener(topics = "events", groupId = "ordered-group")
public void consumeBatch(List<ConsumerRecord<String, Event>> records) {
    // Sort by timestamp for approximate global ordering
    records.sort(Comparator.comparing(ConsumerRecord::timestamp));
    
    for (ConsumerRecord<String, Event> record : records) {
        process(record.value());
    }
}
// Note: This only provides approximate ordering within a batch
// True global ordering across batches requires additional coordination
```

---

## Causal Ordering

```
Causal Ordering: If event A CAUSES event B, A must be processed before B.

Example: User Registration Flow
  1. USER_CREATED (key=user-123) → Topic: users
  2. WELCOME_EMAIL_SENT (key=user-123) → Topic: emails
  3. PROFILE_SETUP (key=user-123) → Topic: users

Problem: Events across different topics have no ordering guarantee.
  WELCOME_EMAIL might be processed before USER_CREATED!

Solutions:

Solution A: Single Topic
  Put all causally related events in one topic with same key.
  USER_CREATED, WELCOME_EMAIL, PROFILE_SETUP all go to topic "user-events"
  with key "user-123" → all in same partition → ordered.

Solution B: Causal Metadata
  Include predecessor event ID in each event:
  {
    "eventId": "evt-002",
    "causedBy": "evt-001",    // Must process evt-001 first
    "type": "WELCOME_EMAIL",
    "userId": "user-123"
  }
  Consumer checks: is evt-001 processed? If not, buffer evt-002.
```

---

## Spring Boot Ordering Patterns

```java
@Configuration
public class OrderedConsumerConfig {

    // Ordered processing: 1 thread per partition
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            orderedListenerFactory(ConsumerFactory<String, Object> cf) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        
        // concurrency = number of partitions for max parallelism
        // Each thread handles 1 partition → ordered per partition
        factory.setConcurrency(6);
        
        // Sequential processing (don't process batch records in parallel)
        factory.getContainerProperties().setAckMode(
            ContainerProperties.AckMode.RECORD);
        
        return factory;
    }
}

@Component
public class OrderedOrderProcessor {
    
    @KafkaListener(
        topics = "orders",
        groupId = "order-processing",
        containerFactory = "orderedListenerFactory"
    )
    public void processOrder(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        
        log.info("Processing {} for key={} from partition={}",
            event.getType(), key, partition);
        
        // Events for the same key (orderId) arrive in order:
        // CREATED → PAID → SHIPPED → DELIVERED
        switch (event.getType()) {
            case CREATED -> orderService.create(event);
            case PAID -> orderService.markPaid(event);
            case SHIPPED -> orderService.markShipped(event);
            case DELIVERED -> orderService.markDelivered(event);
        }
    }
}
```

---

## Common Mistakes

### Mistake 1: Assuming Global Ordering

```java
// BAD: Assuming messages arrive in send order across partitions
kafkaTemplate.send("orders", "key1", event1);
kafkaTemplate.send("orders", "key2", event2);
// event2 might be processed before event1 if different partitions!

// GOOD: Understand ordering is per-partition only
// Use same key for events that must be ordered relative to each other
```

### Mistake 2: Multi-Threaded Processing Breaks Order

```java
// BAD: Processing partition records in parallel
@KafkaListener(topics = "orders")
public void process(ConsumerRecord<String, Order> record) {
    CompletableFuture.runAsync(() -> {
        orderService.process(record.value()); // Async = no ordering!
    });
}

// GOOD: Process synchronously within partition
@KafkaListener(topics = "orders")
public void process(ConsumerRecord<String, Order> record) {
    orderService.process(record.value()); // Sync = ordered
}
```

### Mistake 3: Not Using Idempotent Producer

```java
// BAD: Retries without idempotence can reorder
config.put(ProducerConfig.RETRIES_CONFIG, 3);
config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
// If batch N fails and batch N+1 succeeds, order is broken!

// GOOD: Enable idempotence
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
```

---

## Interview Questions

### Q1: Does Kafka guarantee global ordering?

**Answer:**
No. Kafka only guarantees ordering within a single partition. Messages in different partitions have no ordering guarantee relative to each other. If you need ordering for related events, use the same message key to route them to the same partition. For true global ordering (rare requirement), use a single-partition topic, at the cost of no parallelism.

### Q2: How do retries affect message ordering, and how do you solve it?

**Answer:**
Without idempotent producers, if `max.in.flight.requests.per.connection > 1`, a failed batch can be reordered behind a succeeding subsequent batch. The solution is to enable `enable.idempotence=true`, which uses producer IDs and sequence numbers so the broker can detect and correctly order retried batches. This works with up to 5 in-flight requests, maintaining both ordering and throughput.

### Q3: How would you design a system that requires causal ordering across different event types?

**Answer:**
Put all causally related events in the same topic with the same key. For example, `USER_CREATED`, `ORDER_PLACED`, and `PAYMENT_PROCESSED` for the same user should use `userId` as the key in a single `user-events` topic. If separate topics are required, include causal metadata (predecessor event ID) in each event, and implement a consumer-side buffer that waits for predecessor events before processing dependent events.

# The Outbox Pattern - Solving the Dual-Write Problem

## Table of Contents
1. [Introduction](#introduction)
2. [The Problem: Dual Writes](#the-problem-dual-writes)
3. [How the Outbox Pattern Works](#how-the-outbox-pattern-works)
4. [Implementation Approaches](#implementation-approaches)
5. [Polling-Based Outbox](#polling-based-outbox)
6. [CDC-Based Outbox (Debezium)](#cdc-based-outbox)
7. [Spring Boot Implementation](#spring-boot-implementation)
8. [Outbox Table Design](#outbox-table-design)
9. [Ordering Guarantees](#ordering-guarantees)
10. [Performance Considerations](#performance-considerations)
11. [Common Mistakes](#common-mistakes)
12. [Production Best Practices](#best-practices)
13. [Comparison: Polling vs CDC](#comparison-polling-vs-cdc)
14. [Interview Questions](#interview-questions)

---

## Introduction

The Outbox Pattern is the single most important pattern for building reliable event-driven systems with Kafka. It solves the fundamental problem of atomically updating a database and publishing an event — without distributed transactions.

---

## The Problem: Dual Writes

```
The Dual-Write Problem Illustrated:

Scenario: Order Service creates an order

  ATTEMPT 1: Write DB first, then Kafka
  ┌────────────────────────────────────────────────┐
  │  1. BEGIN TRANSACTION                          │
  │  2. INSERT INTO orders (...)  ──► SUCCESS      │
  │  3. COMMIT                    ──► SUCCESS      │
  │  4. kafka.send("order.created") ──► FAILURE!   │
  │                                                │
  │  Result: Order saved, but NO event published.  │
  │  Downstream services never know about the      │
  │  order. INCONSISTENCY!                         │
  └────────────────────────────────────────────────┘

  ATTEMPT 2: Write Kafka first, then DB
  ┌────────────────────────────────────────────────┐
  │  1. kafka.send("order.created") ──► SUCCESS    │
  │  2. BEGIN TRANSACTION                          │
  │  3. INSERT INTO orders (...)  ──► FAILURE!     │
  │                                                │
  │  Result: Event published, but order NOT saved. │
  │  Consumers process a phantom order.            │
  │  INCONSISTENCY!                                │
  └────────────────────────────────────────────────┘

  ATTEMPT 3: Both in same transaction?
  ┌────────────────────────────────────────────────┐
  │  Kafka is NOT a transactional participant in   │
  │  your DB transaction. You CANNOT do:           │
  │                                                │
  │  BEGIN                                         │
  │    INSERT INTO orders (...);                   │
  │    kafka.send("order.created"); -- NOT SQL!    │
  │  COMMIT;                                       │
  │                                                │
  │  This is fundamentally impossible without      │
  │  2-Phase Commit (2PC), which is fragile and    │
  │  not supported by Kafka.                       │
  └────────────────────────────────────────────────┘
```

---

## How the Outbox Pattern Works

```
The Outbox Pattern Solution:

Step 1: Write BOTH to DB in a SINGLE transaction
┌─────────────────────────────────────────────────────┐
│  BEGIN TRANSACTION                                  │
│    INSERT INTO orders (id, ...) VALUES (...);       │
│    INSERT INTO outbox (id, event_type, payload)     │
│           VALUES (..., 'OrderCreated', '{...}');    │
│  COMMIT;                                            │
│                                                     │
│  Atomic! Both succeed or both fail.                 │
└─────────────────────────────────────────────────────┘

Step 2: A separate process reads outbox and publishes to Kafka
┌─────────────────────────────────────────────────────┐
│  Outbox Relay (Polling or CDC):                     │
│                                                     │
│  1. SELECT * FROM outbox WHERE published = false    │
│     ORDER BY created_at LIMIT 100;                  │
│  2. For each row:                                   │
│     a. kafka.send(row.topic, row.payload);          │
│     b. UPDATE outbox SET published = true           │
│        WHERE id = row.id;                           │
│  3. Repeat on schedule (every 100ms-1s)             │
└─────────────────────────────────────────────────────┘

Complete Flow:
┌──────────┐  Single TX   ┌──────────┐  Poll/CDC  ┌───────┐  Consume  ┌──────────┐
│  Order   │─────────────►│    DB    │───────────►│ Kafka │─────────►│ Payment  │
│ Service  │              │ orders + │            │       │          │ Service  │
│          │              │ outbox   │            │       │          │          │
└──────────┘              └──────────┘            └───────┘          └──────────┘
```

---

## Implementation Approaches

### Approach 1: Polling Publisher

```
┌──────────────┐     poll every      ┌──────────────┐     publish     ┌───────┐
│   outbox     │◄────100ms-1s────────│   Outbox     │───────────────►│ Kafka │
│   table      │                     │  Publisher   │                │       │
└──────────────┘                     └──────────────┘                └───────┘
      ▲                                    │
      │                                    │
      └── mark as published ◄──────────────┘

Pros: Simple, no extra infrastructure
Cons: Polling delay, DB load, harder to scale
```

### Approach 2: CDC with Debezium

```
┌──────────────┐     WAL/binlog      ┌──────────────┐    publish     ┌───────┐
│   outbox     │────────────────────►│  Debezium    │──────────────►│ Kafka │
│   table      │    (real-time)      │  Connector   │               │       │
└──────────────┘                     └──────────────┘               └───────┘

Pros: Real-time, no polling, no DB load
Cons: Requires Kafka Connect, more infrastructure
```

---

## Polling-Based Outbox

### Outbox Table Schema

```sql
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(255) NOT NULL,     -- e.g., 'Order'
    aggregate_id    VARCHAR(255) NOT NULL,     -- e.g., order ID
    event_type      VARCHAR(255) NOT NULL,     -- e.g., 'OrderCreated'
    topic           VARCHAR(255) NOT NULL,     -- Kafka topic name
    partition_key   VARCHAR(255),              -- For Kafka partitioning
    payload         JSONB NOT NULL,            -- Event data
    metadata        JSONB,                     -- Headers, correlation ID
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMP,                 -- NULL = not yet published
    published       BOOLEAN NOT NULL DEFAULT FALSE,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 5
);

-- Index for polling unpublished events efficiently
CREATE INDEX idx_outbox_unpublished
    ON outbox_events (created_at)
    WHERE published = FALSE;

-- Index for cleanup of old published events
CREATE INDEX idx_outbox_published_at
    ON outbox_events (published_at)
    WHERE published = TRUE;
```

---

## Spring Boot Implementation

### Domain Event

```java
public record OrderCreatedEvent(
    String orderId,
    String customerId,
    BigDecimal totalAmount,
    List<OrderItem> items,
    Instant createdAt
) {}
```

### Outbox Entity

```java
@Entity
@Table(name = "outbox_events")
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false)
    private String aggregateType;

    @Column(nullable = false)
    private String aggregateId;

    @Column(nullable = false)
    private String eventType;

    @Column(nullable = false)
    private String topic;

    private String partitionKey;

    @Column(columnDefinition = "jsonb", nullable = false)
    private String payload;

    @Column(columnDefinition = "jsonb")
    private String metadata;

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    private Instant publishedAt;

    @Column(nullable = false)
    private boolean published = false;

    @Column(nullable = false)
    private int retryCount = 0;

    // Getters, setters, builder pattern...
}
```

### Outbox Repository

```java
@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query("SELECT e FROM OutboxEvent e WHERE e.published = false " +
           "ORDER BY e.createdAt ASC")
    List<OutboxEvent> findUnpublishedEvents(Pageable pageable);

    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.published = true " +
           "AND e.publishedAt < :cutoff")
    int deletePublishedEventsBefore(@Param("cutoff") Instant cutoff);
}
```

### Order Service with Outbox

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Transactional  // <-- Single transaction for BOTH writes
    public Order createOrder(CreateOrderRequest request) {
        // 1. Create the order
        Order order = Order.builder()
            .customerId(request.customerId())
            .items(request.items())
            .totalAmount(calculateTotal(request.items()))
            .status(OrderStatus.CREATED)
            .createdAt(Instant.now())
            .build();

        order = orderRepository.save(order);

        // 2. Create the outbox event in the SAME transaction
        OrderCreatedEvent event = new OrderCreatedEvent(
            order.getId(),
            order.getCustomerId(),
            order.getTotalAmount(),
            order.getItems(),
            order.getCreatedAt()
        );

        OutboxEvent outboxEvent = OutboxEvent.builder()
            .aggregateType("Order")
            .aggregateId(order.getId())
            .eventType("OrderCreated")
            .topic("order.events")
            .partitionKey(order.getId())  // Partition by order ID
            .payload(objectMapper.writeValueAsString(event))
            .metadata(buildMetadata())
            .build();

        outboxRepository.save(outboxEvent);

        // Both saved atomically!
        return order;
    }

    private String buildMetadata() {
        Map<String, String> metadata = Map.of(
            "correlationId", MDC.get("correlationId"),
            "source", "order-service",
            "version", "1.0"
        );
        return objectMapper.writeValueAsString(metadata);
    }
}
```

### Outbox Polling Publisher

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxPollingPublisher {

    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 100)  // Poll every 100ms
    @Transactional
    public void publishOutboxEvents() {
        List<OutboxEvent> events = outboxRepository
            .findUnpublishedEvents(PageRequest.of(0, 100));

        for (OutboxEvent event : events) {
            try {
                // Build Kafka headers from metadata
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    event.getTopic(),
                    null,                    // partition (let Kafka decide)
                    event.getPartitionKey(), // key
                    event.getPayload()       // value
                );

                // Add headers
                record.headers()
                    .add("eventType", event.getEventType().getBytes())
                    .add("aggregateId", event.getAggregateId().getBytes())
                    .add("eventId", event.getId().toString().getBytes());

                // Send and wait for acknowledgment
                kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);

                // Mark as published
                event.setPublished(true);
                event.setPublishedAt(Instant.now());
                outboxRepository.save(event);

                log.debug("Published outbox event: {} for aggregate: {}",
                    event.getEventType(), event.getAggregateId());

            } catch (Exception e) {
                event.setRetryCount(event.getRetryCount() + 1);
                log.error("Failed to publish outbox event {}: {}",
                    event.getId(), e.getMessage());

                if (event.getRetryCount() >= event.getMaxRetries()) {
                    log.error("Max retries exceeded for outbox event: {}",
                        event.getId());
                    // Alert operations team
                }
                outboxRepository.save(event);
            }
        }
    }

    // Cleanup old published events (run daily)
    @Scheduled(cron = "0 0 2 * * *")
    @Transactional
    public void cleanupPublishedEvents() {
        Instant cutoff = Instant.now().minus(7, ChronoUnit.DAYS);
        int deleted = outboxRepository.deletePublishedEventsBefore(cutoff);
        log.info("Cleaned up {} published outbox events", deleted);
    }
}
```

---

## CDC-Based Outbox (Debezium)

### Debezium Connector Configuration

```json
{
  "name": "outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "${file:/secrets/db-password}",
    "database.dbname": "orderdb",
    "database.server.name": "order-service",
    "table.include.list": "public.outbox_events",
    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.fields.additional.placement": "event_type:header:eventType",
    "transforms.outbox.route.by.field": "aggregate_type",
    "transforms.outbox.route.topic.replacement": "${routedByValue}.events",
    "tombstones.on.delete": "false",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter"
  }
}
```

### Debezium Outbox Event Router

```
How Debezium routes outbox events:

Database WAL:
┌──────────────────────────────────────────────────────┐
│ INSERT INTO outbox_events:                           │
│   aggregate_type = 'Order'                           │
│   aggregate_id   = 'ord-123'                         │
│   event_type     = 'OrderCreated'                    │
│   payload        = '{"orderId":"ord-123",...}'       │
└──────────────────────────────────────────────────────┘
        │
        ▼ Debezium captures WAL change
┌──────────────────────────────────────────────────────┐
│ EventRouter Transform:                               │
│   Topic: "Order.events" (from aggregate_type)        │
│   Key:   "ord-123"      (from aggregate_id)          │
│   Value: payload JSON                                │
│   Header: eventType = "OrderCreated"                 │
└──────────────────────────────────────────────────────┘
        │
        ▼ Published to Kafka
┌──────────────────────────────────────────────────────┐
│ Topic: Order.events                                  │
│ Partition: hash("ord-123") % num_partitions          │
│ Value: {"orderId":"ord-123","customerId":...}        │
└──────────────────────────────────────────────────────┘
```

---

## Outbox Table Design

### Design Considerations

```
Minimal Outbox Table:
┌────────────────────────────────────────────────────────────────┐
│ Column         │ Type      │ Purpose                           │
├────────────────┼───────────┼───────────────────────────────────┤
│ id             │ UUID      │ Unique event identifier           │
│ aggregate_type │ VARCHAR   │ Domain entity type (Order, User)  │
│ aggregate_id   │ VARCHAR   │ ID of the entity                  │
│ event_type     │ VARCHAR   │ What happened (OrderCreated)      │
│ payload        │ JSONB     │ Full event data                   │
│ created_at     │ TIMESTAMP │ When event was created            │
└────────────────┴───────────┴───────────────────────────────────┘

For CDC: No need for 'published' column — Debezium reads WAL.
         Delete rows after publishing for table hygiene.

For Polling: Add 'published' boolean and 'published_at' timestamp.
```

---

## Ordering Guarantees

```
Ordering with Outbox:

The outbox guarantees at-least-once delivery, but ordering
depends on your implementation:

Polling: Events are ordered by created_at within a single poll batch.
         Multiple publishers can break ordering.

         Solution: Use a SINGLE publisher thread, or partition
                   the outbox table by aggregate_id.

CDC:     Debezium preserves WAL order, which is the transaction
         commit order. This naturally maintains ordering.

Kafka:   Use aggregate_id as the partition key to ensure
         all events for the same entity go to the same partition.

┌──────────────────────────────────────────────────────┐
│  Order ord-123:                                      │
│    Event 1: OrderCreated   ──► Partition 3           │
│    Event 2: OrderPaid      ──► Partition 3           │
│    Event 3: OrderShipped   ──► Partition 3           │
│                                                      │
│  All events for ord-123 are in Partition 3,          │
│  and consumed IN ORDER by a single consumer.         │
└──────────────────────────────────────────────────────┘
```

---

## Performance Considerations

| Factor | Polling | CDC (Debezium) |
|--------|---------|----------------|
| Latency | 100ms-1s (poll interval) | Near real-time (<100ms) |
| DB Load | Extra queries every interval | Zero (reads WAL) |
| Throughput | ~1000-5000 events/sec | ~10,000-50,000 events/sec |
| Scalability | Limited by DB connection pool | Scales with DB replication |
| Ordering | Requires careful implementation | Natural WAL order |
| Complexity | Simple | Requires Kafka Connect |
| Infrastructure | None extra | Kafka Connect cluster |

### Optimization Tips

```java
// Batch publishing for better throughput
@Scheduled(fixedDelay = 100)
@Transactional
public void publishOutboxEventsBatch() {
    List<OutboxEvent> events = outboxRepository
        .findUnpublishedEvents(PageRequest.of(0, 500)); // Larger batch

    if (events.isEmpty()) return;

    // Group by topic for batched sends
    Map<String, List<OutboxEvent>> byTopic = events.stream()
        .collect(Collectors.groupingBy(OutboxEvent::getTopic));

    for (Map.Entry<String, List<OutboxEvent>> entry : byTopic.entrySet()) {
        for (OutboxEvent event : entry.getValue()) {
            // Non-blocking send (don't .get())
            kafkaTemplate.send(event.getTopic(), event.getPartitionKey(),
                    event.getPayload())
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        markAsPublished(event.getId());
                    } else {
                        incrementRetryCount(event.getId());
                    }
                });
        }
    }
}
```

---

## Common Mistakes

### 1. Publishing Outside the Transaction

```java
// WRONG: Event is published OUTSIDE the transaction
@Transactional
public Order createOrder(CreateOrderRequest request) {
    Order order = orderRepository.save(new Order(request));
    // Transaction commits here...
    
    kafkaTemplate.send("orders", order.toEvent()); // NOT atomic!
    return order;
}

// RIGHT: Outbox write is INSIDE the transaction
@Transactional
public Order createOrder(CreateOrderRequest request) {
    Order order = orderRepository.save(new Order(request));
    outboxRepository.save(new OutboxEvent(order)); // Same transaction!
    return order;
}
```

### 2. Not Handling Publisher Crashes

```
If the polling publisher crashes AFTER sending to Kafka
but BEFORE marking as published:

  1. Send to Kafka        ──► SUCCESS
  2. Publisher crashes     ──► CRASH!
  3. Mark as published     ──► NEVER HAPPENS

On restart, the event is re-published (duplicate).

FIX: Consumers MUST be idempotent.
     Use the outbox event ID as a deduplication key.
```

### 3. Outbox Table Growing Unbounded

```java
// Always clean up old published events
@Scheduled(cron = "0 0 */4 * * *")  // Every 4 hours
@Transactional
public void cleanupOutbox() {
    Instant cutoff = Instant.now().minus(24, ChronoUnit.HOURS);
    int deleted = outboxRepository.deletePublishedEventsBefore(cutoff);
    log.info("Cleaned up {} outbox events", deleted);
}
```

---

## Comparison: Polling vs CDC

```
┌────────────────────┬──────────────────┬─────────────────────┐
│ Criteria           │ Polling          │ CDC (Debezium)      │
├────────────────────┼──────────────────┼─────────────────────┤
│ Setup complexity   │ Low              │ Medium-High         │
│ Latency            │ 100ms-1s         │ <100ms              │
│ DB overhead        │ Constant polling │ Zero                │
│ Ordering           │ Tricky           │ Natural             │
│ Scalability        │ Moderate         │ High                │
│ Infrastructure     │ None extra       │ Kafka Connect       │
│ Monitoring         │ Custom           │ Debezium metrics    │
│ When to use        │ < 1000 events/s  │ > 1000 events/s     │
│                    │ Simple setup     │ Production at scale │
└────────────────────┴──────────────────┴─────────────────────┘

Recommendation:
- Start with POLLING for simplicity
- Migrate to CDC when you need:
  - Lower latency
  - Higher throughput
  - Less DB overhead
  - Better ordering guarantees
```

---

## Best Practices

1. **Always use UUID for outbox event IDs** — enables consumer deduplication.
2. **Include correlation ID in metadata** — essential for tracing across services.
3. **Keep payloads lean** — don't embed entire aggregates.
4. **Set up monitoring** — alert on: unpublished count, retry count, publisher lag.
5. **Clean up regularly** — outbox tables grow fast in high-throughput systems.
6. **Test failure scenarios** — kill the publisher mid-batch and verify recovery.
7. **Use partition keys wisely** — aggregate ID ensures ordering per entity.

---

## Interview Questions

### Q1: Why can't you just use Kafka transactions to solve the dual-write problem?

**Answer**: Kafka transactions ensure atomicity across Kafka topics, not across Kafka AND a relational database. The transactional producer guarantees that a set of messages are either all written to Kafka or none are. But there's no way to include a PostgreSQL INSERT in a Kafka transaction. The Outbox pattern bridges this gap by keeping everything within the database transaction boundary, then asynchronously publishing to Kafka.

### Q2: What happens if the outbox publisher crashes after sending to Kafka but before marking the event as published?

**Answer**: The event will be re-published on restart (at-least-once delivery). This is expected and acceptable because consumers must be idempotent anyway. Consumers should use the outbox event ID (sent as a Kafka header) to detect and deduplicate messages.

### Q3: How would you scale the outbox publisher for high throughput?

**Answer**: 
- **Polling**: Use multiple publisher instances, each responsible for a subset of aggregate types. Or partition the outbox table by aggregate_id modulo N.
- **CDC**: Debezium naturally scales with Kafka Connect workers. Add more tasks for parallelism.
- **Both**: Increase batch sizes, use async Kafka sends, and tune Kafka producer settings (linger.ms, batch.size).

### Q4: Compare the Outbox pattern with the Listen-to-Yourself pattern.

**Answer**: In the Outbox pattern, the service writes to a local outbox table and a relay publishes to Kafka. In Listen-to-Yourself, the service publishes to Kafka first, then consumes its own event to update the database. The Outbox pattern is generally preferred because it keeps the database as the source of truth and handles the "what if Kafka is down" scenario more gracefully. Listen-to-Yourself can lose data if the Kafka publish fails.

---

*Next: [03-saga-pattern.md](./03-saga-pattern.md) - Distributed Transactions with Sagas*

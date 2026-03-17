# Event Sourcing with Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [What is Event Sourcing?](#what-is-event-sourcing)
3. [Event Sourcing vs Traditional CRUD](#event-sourcing-vs-crud)
4. [Architecture](#architecture)
5. [Kafka as the Event Store](#kafka-as-event-store)
6. [Building an Event-Sourced System](#building-event-sourced-system)
7. [Spring Boot Implementation](#spring-boot-implementation)
8. [Snapshots](#snapshots)
9. [Projections and Read Models](#projections-and-read-models)
10. [Event Versioning](#event-versioning)
11. [Performance Considerations](#performance-considerations)
12. [Common Mistakes](#common-mistakes)
13. [Best Practices](#best-practices)
14. [Interview Questions](#interview-questions)

---

## Introduction

Event Sourcing is a pattern where the state of an application is derived from a sequence of immutable events rather than from the current state stored in a database. Instead of storing "Order status = SHIPPED", you store every event that happened: OrderCreated, PaymentReceived, ItemPacked, ShipmentDispatched. The current state is computed by replaying these events.

Kafka, with its immutable append-only log, is a natural fit for event sourcing.

---

## What is Event Sourcing?

```
Traditional CRUD (State-Based):
┌──────────────────────────────────────────┐
│  orders table:                           │
│  ┌────────────────────────────────────┐  │
│  │ id: 123                           │  │
│  │ status: SHIPPED      (overwritten)│  │
│  │ amount: $99.99                    │  │
│  │ updated_at: 2025-03-15           │  │
│  └────────────────────────────────────┘  │
│                                          │
│  We ONLY know the current state.         │
│  History is LOST.                        │
└──────────────────────────────────────────┘

Event Sourcing (Event-Based):
┌──────────────────────────────────────────────────────┐
│  events for order 123:                               │
│  ┌──────────────────────────────────────────────┐    │
│  │ 1. OrderCreated   {amount: $99.99, items: []}│    │
│  │ 2. PaymentReceived {paymentId: "pay-456"}    │    │
│  │ 3. ItemPacked      {warehouseId: "wh-1"}     │    │
│  │ 4. ShipmentCreated {trackingId: "TR-789"}    │    │
│  │ 5. OrderShipped    {carrier: "FedEx"}        │    │
│  └──────────────────────────────────────────────┘    │
│                                                      │
│  We know EVERYTHING that happened.                   │
│  Current state = replay all events.                  │
│  Can answer: "When was it packed?" "Who shipped it?" │
└──────────────────────────────────────────────────────┘
```

---

## Event Sourcing vs Traditional CRUD

```
┌──────────────────┬──────────────────────┬──────────────────────┐
│ Aspect           │ CRUD                 │ Event Sourcing       │
├──────────────────┼──────────────────────┼──────────────────────┤
│ Storage          │ Current state only   │ All events (history) │
│ Updates          │ In-place mutation    │ Append new event     │
│ Audit trail      │ Requires extra work  │ Built-in             │
│ Temporal queries │ Not possible         │ Native               │
│ Debugging        │ Limited              │ Full replay          │
│ Schema changes   │ ALTER TABLE          │ Event versioning     │
│ Complexity       │ Low                  │ Higher               │
│ Storage cost     │ Lower                │ Higher               │
│ Read performance │ Direct query         │ Requires projections │
│ Consistency      │ Immediate            │ Eventual (for reads) │
└──────────────────┴──────────────────────┴──────────────────────┘
```

---

## Architecture

```
Event Sourcing Architecture with Kafka:

  Command Side                              Query Side
  (Write Model)                             (Read Model)
  
  ┌──────────┐    Commands    ┌──────────────────┐
  │  Client   │──────────────►│  Command Handler  │
  └──────────┘               │  (Validates +      │
                             │   Creates Events)  │
                             └────────┬───────────┘
                                      │
                                      │ Append events
                                      ▼
                             ┌──────────────────┐
                             │   Kafka Topic     │
                             │  (Event Store)    │
                             │                   │
                             │  OrderCreated     │
                             │  PaymentReceived  │
                             │  ItemPacked       │
                             │  OrderShipped     │
                             └────────┬───────────┘
                                      │
                          ┌───────────┼───────────┐
                          ▼           ▼           ▼
                    ┌──────────┐┌──────────┐┌──────────┐
                    │Projection││Projection││Projection│
                    │  (SQL)   ││(Elastic) ││(Redis)   │
                    └──────────┘└──────────┘└──────────┘
                          │           │           │
                          ▼           ▼           ▼
                    ┌──────────┐┌──────────┐┌──────────┐
                    │  Order   ││  Search  ││  Cache   │
                    │  Status  ││  Index   ││  View    │
                    └──────────┘└──────────┘└──────────┘
```

---

## Kafka as the Event Store

### Why Kafka Works for Event Sourcing

```
Kafka's log is naturally event-sourced:

  Topic: order-events
  Partition 0 (orders with key hash → 0):
  ┌─────┬─────┬─────┬─────┬─────┬─────┐
  │  0  │  1  │  2  │  3  │  4  │  5  │ ◄── Offsets
  ├─────┼─────┼─────┼─────┼─────┼─────┤
  │ Crt │ Pay │ Pak │ Shp │ Crt │ Pay │ ◄── Events
  │ord1 │ord1 │ord1 │ord1 │ord5 │ord5 │
  └─────┴─────┴─────┴─────┴─────┴─────┘

  Properties that make Kafka suitable:
  ✓ Append-only (immutable log)
  ✓ Ordered within partition
  ✓ Durable and replicated
  ✓ Replayable from any offset
  ✓ High throughput
  ✓ Long retention (can be infinite)

  Limitations:
  ✗ No per-aggregate query (must consume entire partition)
  ✗ No conditional writes (optimistic concurrency requires workaround)
  ✗ Compaction can lose intermediate events
```

### Configuration for Event Store

```properties
# Kafka topic configuration for event sourcing
# CRITICAL: Set retention to infinite for event store topics
retention.ms=-1
retention.bytes=-1

# Do NOT use log compaction for event sourcing
# (compaction removes intermediate events — NEVER do this)
cleanup.policy=delete

# Use replication factor 3 for durability
replication.factor=3
min.insync.replicas=2

# Partition by aggregate ID
# (all events for one order go to the same partition)
```

---

## Spring Boot Implementation

### Event Base Class

```java
public abstract class DomainEvent {
    private final String eventId = UUID.randomUUID().toString();
    private final String aggregateId;
    private final String eventType;
    private final int version;
    private final Instant timestamp = Instant.now();

    protected DomainEvent(String aggregateId, String eventType, int version) {
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.version = version;
    }

    // Getters...
}
```

### Order Events

```java
public class OrderCreatedEvent extends DomainEvent {
    private final String customerId;
    private final BigDecimal totalAmount;
    private final List<OrderItem> items;

    public OrderCreatedEvent(String orderId, String customerId,
            BigDecimal totalAmount, List<OrderItem> items) {
        super(orderId, "OrderCreated", 1);
        this.customerId = customerId;
        this.totalAmount = totalAmount;
        this.items = items;
    }
}

public class PaymentReceivedEvent extends DomainEvent {
    private final String paymentId;
    private final BigDecimal amount;

    public PaymentReceivedEvent(String orderId, String paymentId,
            BigDecimal amount) {
        super(orderId, "PaymentReceived", 1);
        this.paymentId = paymentId;
        this.amount = amount;
    }
}

public class OrderShippedEvent extends DomainEvent {
    private final String trackingNumber;
    private final String carrier;

    public OrderShippedEvent(String orderId, String trackingNumber,
            String carrier) {
        super(orderId, "OrderShipped", 1);
        this.trackingNumber = trackingNumber;
        this.carrier = carrier;
    }
}
```

### Event-Sourced Aggregate

```java
public class OrderAggregate {

    private String orderId;
    private String customerId;
    private OrderStatus status;
    private BigDecimal totalAmount;
    private List<OrderItem> items;
    private String trackingNumber;
    private int version = 0;

    // Rebuild state from events
    public static OrderAggregate fromEvents(List<DomainEvent> events) {
        OrderAggregate aggregate = new OrderAggregate();
        for (DomainEvent event : events) {
            aggregate.apply(event);
        }
        return aggregate;
    }

    // Apply event to update state
    public void apply(DomainEvent event) {
        switch (event) {
            case OrderCreatedEvent e -> {
                this.orderId = e.getAggregateId();
                this.customerId = e.getCustomerId();
                this.totalAmount = e.getTotalAmount();
                this.items = e.getItems();
                this.status = OrderStatus.CREATED;
            }
            case PaymentReceivedEvent e -> {
                this.status = OrderStatus.PAID;
            }
            case OrderShippedEvent e -> {
                this.status = OrderStatus.SHIPPED;
                this.trackingNumber = e.getTrackingNumber();
            }
            default -> throw new IllegalArgumentException(
                "Unknown event type: " + event.getClass().getSimpleName());
        }
        this.version++;
    }

    // Command handler: Create order
    public static List<DomainEvent> create(CreateOrderCommand cmd) {
        // Validate business rules
        if (cmd.items().isEmpty()) {
            throw new IllegalArgumentException("Order must have items");
        }

        return List.of(new OrderCreatedEvent(
            UUID.randomUUID().toString(),
            cmd.customerId(),
            cmd.totalAmount(),
            cmd.items()
        ));
    }

    // Command handler: Ship order
    public List<DomainEvent> ship(ShipOrderCommand cmd) {
        if (this.status != OrderStatus.PAID) {
            throw new IllegalStateException(
                "Cannot ship order in status: " + this.status);
        }

        return List.of(new OrderShippedEvent(
            this.orderId,
            cmd.trackingNumber(),
            cmd.carrier()
        ));
    }
}
```

### Event Store Service

```java
@Service
@RequiredArgsConstructor
public class KafkaEventStore {

    private final KafkaTemplate<String, DomainEvent> kafkaTemplate;
    private final Consumer<String, DomainEvent> eventConsumer;
    private static final String EVENTS_TOPIC = "order-events";

    // Append events to Kafka
    public void appendEvents(String aggregateId, List<DomainEvent> events) {
        for (DomainEvent event : events) {
            ProducerRecord<String, DomainEvent> record = new ProducerRecord<>(
                EVENTS_TOPIC,
                aggregateId,  // Key ensures same partition
                event
            );
            record.headers().add("eventType",
                event.getEventType().getBytes());
            record.headers().add("eventId",
                event.getEventId().getBytes());

            kafkaTemplate.send(record).join(); // Synchronous for ordering
        }
    }

    // Load aggregate by replaying events
    public OrderAggregate loadAggregate(String aggregateId) {
        List<DomainEvent> events = loadEvents(aggregateId);
        if (events.isEmpty()) {
            throw new AggregateNotFoundException(aggregateId);
        }
        return OrderAggregate.fromEvents(events);
    }

    // Load all events for an aggregate from Kafka
    private List<DomainEvent> loadEvents(String aggregateId) {
        // This is simplified — in production, use a snapshot store
        // or a dedicated event store database alongside Kafka
        // Kafka is not optimized for per-key lookups
        // See "Snapshots" section below
        return eventRepository.findByAggregateId(aggregateId);
    }
}
```

---

## Snapshots

```
Why Snapshots?

Without snapshots, rebuilding an aggregate requires replaying
ALL events from the beginning. For a busy aggregate:

  Order created 2 years ago:
  └── 500 events to replay just to get current state
      (OrderCreated, ItemAdded x 20, PaymentProcessed, 
       StatusChanged x 50, NoteAdded x 200, ...)

With snapshots:
  1. Store snapshot every N events (e.g., every 100)
  2. To rebuild: Load latest snapshot + replay events AFTER snapshot
  
  ┌────────────────────────────────────────────────┐
  │ Events: [1] [2] [3] ... [100] [101] ... [500] │
  │                            ▲                   │
  │                         Snapshot               │
  │                         (state at event 100)   │
  │                                                │
  │ Rebuild: Load snapshot + replay [101]-[500]    │
  │ Instead of replaying all [1]-[500]             │
  └────────────────────────────────────────────────┘
```

### Snapshot Implementation

```java
@Entity
@Table(name = "aggregate_snapshots")
public class AggregateSnapshot {
    @Id
    private String aggregateId;
    private String aggregateType;

    @Column(columnDefinition = "jsonb")
    private String state;        // Serialized aggregate state

    private int version;          // Event version at snapshot time
    private Instant createdAt;
}

@Service
public class SnapshotStore {

    private final SnapshotRepository snapshotRepo;
    private final ObjectMapper objectMapper;
    private static final int SNAPSHOT_INTERVAL = 100;

    public OrderAggregate loadWithSnapshot(String aggregateId,
            List<DomainEvent> allEvents) {
        // Try to load snapshot
        Optional<AggregateSnapshot> snapshot =
            snapshotRepo.findById(aggregateId);

        OrderAggregate aggregate;
        List<DomainEvent> eventsToReplay;

        if (snapshot.isPresent()) {
            // Restore from snapshot
            aggregate = objectMapper.readValue(
                snapshot.get().getState(), OrderAggregate.class);
            // Only replay events AFTER the snapshot
            eventsToReplay = allEvents.stream()
                .filter(e -> e.getVersion() > snapshot.get().getVersion())
                .toList();
        } else {
            aggregate = new OrderAggregate();
            eventsToReplay = allEvents;
        }

        // Replay remaining events
        for (DomainEvent event : eventsToReplay) {
            aggregate.apply(event);
        }

        // Create new snapshot if needed
        if (aggregate.getVersion() % SNAPSHOT_INTERVAL == 0) {
            saveSnapshot(aggregate);
        }

        return aggregate;
    }

    private void saveSnapshot(OrderAggregate aggregate) {
        AggregateSnapshot snapshot = new AggregateSnapshot();
        snapshot.setAggregateId(aggregate.getOrderId());
        snapshot.setAggregateType("Order");
        snapshot.setState(objectMapper.writeValueAsString(aggregate));
        snapshot.setVersion(aggregate.getVersion());
        snapshot.setCreatedAt(Instant.now());
        snapshotRepo.save(snapshot);
    }
}
```

---

## Projections and Read Models

```
Projections turn events into queryable read models:

Events in Kafka:
  OrderCreated → PaymentReceived → ItemPacked → OrderShipped

Projection 1: Order Status View (SQL)
┌─────────────────────────────────────────────────┐
│ SELECT * FROM order_status_view WHERE id = 123  │
│                                                 │
│ { id: 123, status: "SHIPPED", amount: $99.99,  │
│   shipped_at: "2025-03-15", tracking: "TR-789"} │
└─────────────────────────────────────────────────┘

Projection 2: Customer Order History (Elasticsearch)
┌─────────────────────────────────────────────────┐
│ GET /orders/_search?q=customer:456              │
│                                                 │
│ Returns all orders for customer 456 with full   │
│ text search across order details.               │
└─────────────────────────────────────────────────┘

Projection 3: Revenue Dashboard (Redis)
┌─────────────────────────────────────────────────┐
│ GET revenue:daily:2025-03-15                    │
│                                                 │
│ Returns aggregated daily revenue from all       │
│ PaymentReceived events.                         │
└─────────────────────────────────────────────────┘
```

### Projection Consumer

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderStatusProjection {

    private final JdbcTemplate jdbcTemplate;

    @KafkaListener(topics = "order-events", groupId = "order-status-projection")
    public void project(DomainEvent event) {
        switch (event) {
            case OrderCreatedEvent e -> {
                jdbcTemplate.update(
                    "INSERT INTO order_status_view " +
                    "(order_id, customer_id, status, amount, created_at) " +
                    "VALUES (?, ?, 'CREATED', ?, ?)" +
                    "ON CONFLICT (order_id) DO NOTHING",
                    e.getAggregateId(), e.getCustomerId(),
                    e.getTotalAmount(), e.getTimestamp());
            }
            case PaymentReceivedEvent e -> {
                jdbcTemplate.update(
                    "UPDATE order_status_view SET status = 'PAID', " +
                    "payment_id = ?, paid_at = ? WHERE order_id = ?",
                    e.getPaymentId(), e.getTimestamp(), e.getAggregateId());
            }
            case OrderShippedEvent e -> {
                jdbcTemplate.update(
                    "UPDATE order_status_view SET status = 'SHIPPED', " +
                    "tracking_number = ?, shipped_at = ? WHERE order_id = ?",
                    e.getTrackingNumber(), e.getTimestamp(),
                    e.getAggregateId());
            }
            default -> log.debug("Ignoring event: {}", event.getEventType());
        }
    }
}
```

---

## Event Versioning

```
When events evolve over time:

Version 1: OrderCreatedEvent
{
  "orderId": "123",
  "amount": 99.99
}

Version 2: OrderCreatedEvent (added currency)
{
  "orderId": "123",
  "amount": 99.99,
  "currency": "USD"      ◄── New field
}

Version 3: OrderCreatedEvent (split amount)
{
  "orderId": "123",
  "subtotal": 89.99,     ◄── Renamed/split
  "tax": 10.00,          ◄── New field
  "currency": "USD"
}

Strategy: Use an Upcaster to transform old events to new format
during replay, WITHOUT modifying the stored events.
```

### Upcaster Implementation

```java
@Component
public class OrderEventUpcaster {

    public DomainEvent upcast(JsonNode rawEvent, int eventVersion) {
        String eventType = rawEvent.get("eventType").asText();

        return switch (eventType) {
            case "OrderCreated" -> upcastOrderCreated(rawEvent, eventVersion);
            default -> deserializeCurrentVersion(rawEvent);
        };
    }

    private OrderCreatedEvent upcastOrderCreated(JsonNode raw, int version) {
        if (version == 1) {
            // V1 -> V3: Add default currency, split amount
            return new OrderCreatedEvent(
                raw.get("orderId").asText(),
                raw.get("customerId").asText(),
                raw.get("amount").decimalValue(),  // subtotal = amount
                BigDecimal.ZERO,                    // tax = 0 (unknown)
                "USD",                              // default currency
                parseItems(raw.get("items"))
            );
        } else if (version == 2) {
            // V2 -> V3: Split amount into subtotal + tax
            return new OrderCreatedEvent(
                raw.get("orderId").asText(),
                raw.get("customerId").asText(),
                raw.get("amount").decimalValue(),
                BigDecimal.ZERO,
                raw.get("currency").asText(),
                parseItems(raw.get("items"))
            );
        }
        // Current version
        return deserialize(raw, OrderCreatedEvent.class);
    }
}
```

---

## Performance Considerations

| Concern | Solution |
|---------|----------|
| Slow aggregate rebuild | Use snapshots every N events |
| High storage cost | Separate hot/cold storage; archive old events |
| Slow projections | Parallel consumers, batch writes, caching |
| Event replay takes hours | Incremental projections, don't rebuild from scratch |
| Too many events per aggregate | Review aggregate boundaries, consider splitting |

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Using Kafka compaction for event store | Loses intermediate events | Use `cleanup.policy=delete` with infinite retention |
| Putting business logic in projections | Inconsistent read models | Business logic only in aggregate |
| Not versioning events | Breaking changes on replay | Version from day one |
| Rebuilding aggregate from Kafka directly | Extremely slow at scale | Use snapshot + event store DB |
| Skipping idempotent projections | Duplicates in read model | Use event ID for dedup |
| Mixing commands and events | Confused responsibility | Events describe what happened; commands request action |

---

## Best Practices

1. **Events are immutable facts** — never delete or modify stored events.
2. **Use upcasters** — transform old events to new format during replay.
3. **Snapshot regularly** — don't replay thousands of events for every read.
4. **Keep aggregates small** — an aggregate with 10,000 events signals a design problem.
5. **Design events carefully** — they are your permanent record and API contract.
6. **Make projections rebuildable** — you should be able to rebuild any read model from events.
7. **Use Kafka + dedicated event store** — Kafka for distribution, dedicated DB for per-aggregate queries.

---

## Interview Questions

### Q1: When would you NOT use Event Sourcing?

**Answer**: Event Sourcing adds significant complexity. Avoid it when:
- Simple CRUD operations are sufficient
- No need for audit trails or temporal queries
- Team is not experienced with the pattern
- The domain doesn't have meaningful state transitions
- Storage cost is a concern and events are high volume
- Strong consistency is required without the complexity of CQRS

### Q2: How do you handle GDPR "right to be forgotten" with Event Sourcing?

**Answer**: This is a major challenge because events are immutable. Strategies:
1. **Crypto-shredding**: Encrypt personal data with a per-user key. To "forget", delete the key. Events become unreadable.
2. **Separate personal data**: Store PII in a separate, deletable store. Events only reference user ID.
3. **Event transformation**: Replace personal data in events with anonymized data (requires careful implementation).

### Q3: Explain the relationship between Event Sourcing and CQRS.

**Answer**: They are complementary but independent patterns. Event Sourcing stores state as events (write model). CQRS separates read and write models. Together: events are written to the event store (command side), and projections build optimized read models (query side). You can use Event Sourcing without CQRS (rebuild state from events for both reads and writes) or CQRS without Event Sourcing (different read/write models but current-state storage).

---

*Next: [05-event-choreography.md](./05-event-choreography.md) - Service Coordination Through Events*

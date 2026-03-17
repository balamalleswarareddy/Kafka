# Kafka Design Patterns Overview

## Table of Contents
1. [Introduction](#introduction)
2. [Why Design Patterns Matter for Kafka](#why-design-patterns-matter)
3. [Pattern Categories](#pattern-categories)
4. [Pattern Selection Matrix](#pattern-selection-matrix)
5. [Architecture Overview](#architecture-overview)
6. [When to Use Which Pattern](#when-to-use-which-pattern)
7. [Anti-Patterns to Avoid](#anti-patterns-to-avoid)
8. [Common Mistakes](#common-mistakes)
9. [Best Practices](#best-practices)
10. [Interview Questions](#interview-questions)

---

## Introduction

Design patterns in Kafka-based systems are proven, reusable solutions to recurring architectural problems in event-driven and distributed systems. As your system evolves from a simple producer-consumer pair into a complex mesh of microservices, these patterns become the backbone of reliability, consistency, and maintainability.

This section covers the most important patterns used in production Kafka architectures: Outbox, Saga, Event Sourcing, CQRS, Event Choreography, and the Strangler Fig pattern for legacy migration.

---

## Why Design Patterns Matter for Kafka

```
The Dual-Write Problem (The Root of Most Issues):
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Service A receives HTTP request:                           │
│                                                             │
│    Step 1: Write to Database       ──► SUCCESS              │
│    Step 2: Publish to Kafka        ──► FAILURE (crash!)     │
│                                                             │
│  Result: Database updated, but no event published.          │
│          Downstream services are now INCONSISTENT.          │
│                                                             │
│  This is NOT a Kafka problem — it's a distributed           │
│  systems problem. Patterns like Outbox solve it.            │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

Without patterns, you face:
- **Data inconsistency** between services
- **Lost events** during failures
- **Tight coupling** between services
- **Impossible debugging** in production
- **Unmanageable complexity** as services grow

---

## Pattern Categories

```
┌─────────────────────────────────────────────────────────────────┐
│                  Kafka Design Pattern Categories                │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  1. DATA CONSISTENCY PATTERNS                                   │
│     ├── Outbox Pattern          (Solve dual-write)              │
│     ├── Saga Pattern            (Distributed transactions)      │
│     └── Event Sourcing          (Immutable event log)           │
│                                                                 │
│  2. SERVICE COORDINATION PATTERNS                               │
│     ├── Event Choreography      (Decentralized coordination)    │
│     └── CQRS                    (Read/write separation)         │
│                                                                 │
│  3. MIGRATION PATTERNS                                          │
│     └── Strangler Fig           (Legacy system migration)       │
│                                                                 │
│  4. MESSAGING PATTERNS                                          │
│     ├── Claim Check             (Large payloads)                │
│     ├── Content Enricher        (Data augmentation)             │
│     ├── Message Router          (Dynamic routing)               │
│     └── Competing Consumers     (Load distribution)             │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Pattern Selection Matrix

```
┌───────────────────────┬─────────────────────────────────────────────┐
│ Problem               │ Recommended Pattern                         │
├───────────────────────┼─────────────────────────────────────────────┤
│ DB + Kafka write      │ Outbox Pattern                              │
│ consistency           │                                             │
├───────────────────────┼─────────────────────────────────────────────┤
│ Multi-service         │ Saga Pattern (Choreography or Orchestration)│
│ transaction           │                                             │
├───────────────────────┼─────────────────────────────────────────────┤
│ Full audit trail /    │ Event Sourcing                              │
│ temporal queries      │                                             │
├───────────────────────┼─────────────────────────────────────────────┤
│ Read-heavy workload   │ CQRS                                       │
│ with different models │                                             │
├───────────────────────┼─────────────────────────────────────────────┤
│ Service decoupling    │ Event Choreography                          │
│ without orchestrator  │                                             │
├───────────────────────┼─────────────────────────────────────────────┤
│ Migrating monolith    │ Strangler Fig Pattern                       │
│ to microservices      │                                             │
├───────────────────────┼─────────────────────────────────────────────┤
│ Large message         │ Claim Check Pattern                         │
│ payloads (>1MB)       │                                             │
└───────────────────────┴─────────────────────────────────────────────┘
```

---

## Architecture Overview

### How Patterns Compose in a Real System

```
┌─────────────────────────────────────────────────────────────────────┐
│                    E-Commerce System Example                        │
│                                                                     │
│  ┌──────────┐    Outbox     ┌───────────┐    Saga      ┌────────┐  │
│  │  Order   │──────────────►│   Kafka   │─────────────►│Payment │  │
│  │ Service  │   Pattern     │  Cluster  │  Pattern     │Service │  │
│  │(EventSrc)│               │           │              │        │  │
│  └──────────┘               │           │              └────────┘  │
│       │                     │           │                    │      │
│       │ CQRS                │           │              Choreography │
│       ▼                     │           │                    │      │
│  ┌──────────┐               │           │              ┌────────┐  │
│  │  Read    │               │           │◄─────────────│Shipping│  │
│  │  Model   │               │           │              │Service │  │
│  │(Elastic) │               └───────────┘              └────────┘  │
│  └──────────┘                                                      │
│                                                                     │
│  Legacy Monolith ──── Strangler Fig Pattern ────► New Services      │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

## When to Use Which Pattern

### Decision Flowchart

```
Start: What problem are you solving?
│
├── "I need DB + Kafka atomicity"
│   └── Use OUTBOX PATTERN
│       └── Consider CDC (Debezium) for high throughput
│
├── "I need multi-service transactions"
│   ├── < 5 services involved?
│   │   └── Use CHOREOGRAPHY-BASED SAGA
│   └── >= 5 services or complex compensation?
│       └── Use ORCHESTRATION-BASED SAGA
│
├── "I need complete audit trail"
│   └── Use EVENT SOURCING
│       └── Pair with CQRS for read optimization
│
├── "Read and write models are very different"
│   └── Use CQRS
│       └── Kafka as the change feed
│
├── "I'm decomposing a monolith"
│   └── Use STRANGLER FIG
│       └── Kafka as the integration layer
│
└── "Services need loose coupling"
    └── Use EVENT CHOREOGRAPHY
```

---

## Anti-Patterns to Avoid

### 1. The God Topic

```
BAD: Everything goes to one topic
┌──────────┐
│  topic:  │ ◄── Orders, Payments, Users, Inventory, Emails...
│  events  │     (Impossible to scale, manage, or reason about)
└──────────┘

GOOD: Domain-specific topics
┌────────────────┐  ┌────────────────┐  ┌────────────────┐
│ order.events   │  │ payment.events │  │ user.events    │
└────────────────┘  └────────────────┘  └────────────────┘
```

### 2. Distributed Monolith

```
BAD: Synchronous communication hidden behind Kafka
Service A ──publish──► Kafka ──consume──► Service B ──reply──► Kafka ──consume──► Service A
                                                                   (blocking wait!)

GOOD: True asynchronous event-driven design
Service A ──publish──► Kafka ──consume──► Service B ──publish──► Kafka
(Service A continues processing; doesn't wait for B)
```

### 3. Event Payload Bloat

```java
// BAD: Putting everything in the event
public class OrderCreatedEvent {
    private Order order;              // Full order object
    private Customer customer;        // Full customer object
    private List<Product> products;   // Full product catalog
    private ShippingAddress address;  // Full address
    // This event is 50KB+ — WAY too big
}

// GOOD: Lean event with references
public class OrderCreatedEvent {
    private String orderId;
    private String customerId;
    private BigDecimal totalAmount;
    private Instant createdAt;
    // Consumers look up details they need from their own store
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Using Kafka as a database | Data loss, no query support | Use proper DB + Outbox |
| Tight coupling via shared event schemas | Breaking changes cascade | Use Schema Registry + evolution |
| No idempotency in consumers | Duplicate processing | Add idempotency keys |
| Ignoring ordering requirements | Business logic errors | Partition by entity ID |
| Over-engineering with Event Sourcing | Complexity explosion | Start simple, evolve as needed |
| No dead letter queue | Silent data loss | Always configure DLT |
| Synchronous mindset in async system | Latency, fragility | Embrace eventual consistency |

---

## Best Practices

1. **Start Simple**: Begin with basic pub/sub; add patterns only when the problem demands it.
2. **Design Events First**: Events are your API contract. Design them before the code.
3. **Make Consumers Idempotent**: Every consumer must handle duplicate events safely.
4. **Use Correlation IDs**: Trace requests across services for debugging.
5. **Schema Evolution**: Plan for backward/forward compatibility from day one.
6. **Monitor Everything**: Consumer lag, processing rates, error rates, DLT sizes.
7. **Test Failure Scenarios**: Network partitions, broker crashes, slow consumers.
8. **Document Event Flows**: Maintain up-to-date diagrams of event flows.

---

## Interview Questions

### Q1: What is the dual-write problem and how do you solve it?

**Answer**: The dual-write problem occurs when a service needs to update a local database AND publish an event to Kafka atomically. If one succeeds and the other fails, the system becomes inconsistent. Solutions:

1. **Outbox Pattern**: Write the event to an "outbox" table in the same DB transaction. A separate process reads the outbox and publishes to Kafka.
2. **CDC (Change Data Capture)**: Tools like Debezium capture database changes and publish them to Kafka.
3. **Event Sourcing**: The event IS the source of truth; no separate DB write needed.

### Q2: When would you choose Choreography over Orchestration for Sagas?

**Answer**: 
- **Choreography** when: Few services (2-4), simple flows, teams want autonomy, low coupling is critical.
- **Orchestration** when: Many services (5+), complex compensation logic, need centralized monitoring, business process is well-defined.

### Q3: Can you use Kafka as your primary database?

**Answer**: Kafka is NOT a database, but it can serve as a system of record with Event Sourcing. Key differences:
- Kafka has no arbitrary query support (no WHERE clause)
- Kafka retention is time/size-based (not permanent by default, though compaction helps)
- Kafka is optimized for sequential reads, not random access
- Use Kafka as the event log + a derived materialized view (CQRS) for queries.

### Q4: How do you handle schema changes in a running Kafka system?

**Answer**: Use Schema Registry with compatibility rules:
- **Backward compatible**: New schema can read old data (add optional fields)
- **Forward compatible**: Old schema can read new data (don't remove fields)
- **Full compatible**: Both directions work
- Always version your schemas and test compatibility before deploying.

### Q5: What patterns would you use to migrate a monolith to microservices using Kafka?

**Answer**: 
1. **Strangler Fig Pattern**: Route traffic through Kafka, gradually replacing monolith functionality.
2. **Outbox Pattern**: Add an outbox table to the monolith to publish events.
3. **CDC**: Use Debezium to capture monolith DB changes without modifying monolith code.
4. **Event Choreography**: New services consume events and build their own read models.
5. **CQRS**: Separate read/write paths to allow incremental migration.

---

*Next: [02-outbox-pattern.md](./02-outbox-pattern.md) - Solving the Dual-Write Problem*

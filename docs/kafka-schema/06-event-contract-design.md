# Event Contract Design

## Table of Contents
1. [Introduction](#introduction)
2. [What is an Event Contract?](#what-is-an-event-contract)
3. [Event Design Principles](#event-design-principles)
4. [Event Structure](#event-structure)
5. [Event Naming Conventions](#event-naming-conventions)
6. [Event Payload Design](#event-payload-design)
7. [Thin vs Fat Events](#thin-vs-fat-events)
8. [Event Versioning Strategy](#event-versioning-strategy)
9. [Event Catalog](#event-catalog)
10. [Cross-Team Event Governance](#cross-team-governance)
11. [Common Mistakes](#common-mistakes)
12. [Best Practices](#best-practices)
13. [Interview Questions](#interview-questions)

---

## Introduction

Event contracts define the structure, semantics, and evolution rules for events in your Kafka-based system. They are the API contracts of event-driven architecture. Well-designed event contracts enable independent team development, reliable integration, and long-term system maintainability.

---

## What is an Event Contract?

```
An Event Contract specifies:

┌─────────────────────────────────────────────────────┐
│ Event Contract: OrderCreatedEvent                   │
├─────────────────────────────────────────────────────┤
│ Name:        OrderCreatedEvent                      │
│ Topic:       order.events                           │
│ Version:     3                                      │
│ Owner:       Order Service Team                     │
│ Compatibility: FULL_TRANSITIVE                      │
│                                                     │
│ Schema:                                             │
│   orderId:    string (required, UUID)               │
│   customerId: string (required, UUID)               │
│   amount:     decimal (required, > 0)               │
│   currency:   string (default: "USD", ISO 4217)     │
│   items:      array of OrderItem (required, > 0)    │
│   createdAt:  timestamp-millis (required)            │
│                                                     │
│ Semantics:                                          │
│   Published when: A new order is placed             │
│   Guarantees: At-least-once delivery                │
│   Ordering: Per orderId (partition key)             │
│   Idempotency: Use eventId for deduplication        │
│                                                     │
│ Consumers:                                          │
│   - Payment Service (reserve funds)                 │
│   - Inventory Service (check stock)                 │
│   - Analytics Service (track conversions)           │
│                                                     │
│ SLA:                                                │
│   - Latency: < 100ms from order creation            │
│   - Throughput: up to 10,000 events/sec             │
│   - Retention: 30 days                              │
└─────────────────────────────────────────────────────┘
```

---

## Event Design Principles

### 1. Events Describe Facts, Not Commands

```
GOOD (fact — what happened):
  OrderCreated      → "An order was created"
  PaymentReceived   → "A payment was received"
  ItemShipped       → "An item was shipped"

BAD (command — what to do):
  ProcessPayment    → "Hey, process this payment" (coupling!)
  ShipItem          → "Hey, ship this item" (coupling!)
  SendNotification  → "Hey, send a notification" (coupling!)

Why it matters:
  Facts: Multiple consumers react independently. Adding consumers
         doesn't require changing the publisher.
  Commands: Creates point-to-point coupling. The publisher must
           know who will process the command.
```

### 2. Events are Immutable

```
Once published, events NEVER change:
  ✓ Append new events (OrderUpdated, OrderCancelled)
  ✗ Modify existing events
  ✗ Delete events (except via retention policy)

This is fundamental to:
  - Event sourcing (rebuild state from events)
  - Audit trails (complete history)
  - Replayability (re-process from any point)
```

### 3. Events are Self-Describing

```
Every event should carry enough context to be useful
WITHOUT requiring the consumer to look up additional data:

GOOD:
{
  "eventId": "evt-123",
  "eventType": "OrderCreated",
  "orderId": "ord-456",
  "customerId": "cust-789",
  "totalAmount": 99.99,
  "currency": "USD",
  "timestamp": "2025-03-15T10:30:00Z"
}

BAD (requires lookups):
{
  "orderId": "ord-456"
  // Consumer must call Order Service API to get details
  // This defeats the purpose of event-driven architecture
}
```

---

## Event Structure

### Standard Event Envelope

```json
{
  "header": {
    "eventId": "550e8400-e29b-41d4-a716-446655440000",
    "eventType": "com.example.events.OrderCreatedEvent",
    "version": 3,
    "timestamp": "2025-03-15T10:30:00.000Z",
    "source": "order-service",
    "correlationId": "req-abc-123",
    "causationId": "evt-previous-456"
  },
  "payload": {
    "orderId": "ord-789",
    "customerId": "cust-012",
    "totalAmount": 99.99,
    "currency": "USD",
    "items": [...]
  }
}
```

### Header Fields Explained

```
┌─────────────────┬────────────────────────────────────────┐
│ Field           │ Purpose                                │
├─────────────────┼────────────────────────────────────────┤
│ eventId         │ Unique ID for idempotency/dedup        │
│ eventType       │ Fully qualified event type name        │
│ version         │ Schema version number                  │
│ timestamp       │ When the event occurred (not published)│
│ source          │ Which service produced the event       │
│ correlationId   │ Trace ID for the entire business flow  │
│ causationId     │ ID of the event that caused this one   │
└─────────────────┴────────────────────────────────────────┘

correlationId vs causationId:
  User request → OrderCreated → PaymentReserved → StockReserved
  
  All share correlationId: "req-abc-123" (trace the flow)
  
  StockReserved.causationId = PaymentReserved.eventId
  PaymentReserved.causationId = OrderCreated.eventId
  (trace cause-and-effect chain)
```

---

## Event Naming Conventions

```
Domain-Driven Naming:

Pattern: {AggregateType}{PastTenseVerb}
  OrderCreated
  OrderShipped
  PaymentReceived
  InventoryReserved
  CustomerRegistered

Topic Naming:
  Pattern: {domain}.{aggregate}.events
  Examples:
    order.events
    payment.events
    inventory.events
    customer.events

  Or with environment:
    prod.order.events
    staging.order.events

Namespace (Avro):
  com.{company}.{domain}.events
  com.example.order.events.OrderCreatedEvent
  com.example.payment.events.PaymentReceivedEvent
```

---

## Event Payload Design

### Do Include

```
✓ Entity identifiers (orderId, customerId)
✓ Business-relevant data (amount, currency, status)
✓ Timestamps (when the business event occurred)
✓ Correlation metadata (for tracing)
✓ Enough context for consumers to act independently
```

### Don't Include

```
✗ Internal implementation details (database IDs, table names)
✗ Sensitive data without encryption (passwords, tokens)
✗ Large binary data (put in object store, reference in event)
✗ Entire aggregate state (keep events focused)
✗ Data from other domains (consumers should own their data)
✗ Derived/computed data (let consumers compute what they need)
```

---

## Thin vs Fat Events

```
THIN EVENT (Notification style):
{
  "eventType": "OrderCreated",
  "orderId": "ord-123"
}
  Pros: Small, fast, low coupling
  Cons: Consumers must query for details (more network calls)
  Use when: Consumers only need a trigger, not data


FAT EVENT (State transfer style):
{
  "eventType": "OrderCreated",
  "orderId": "ord-123",
  "customerId": "cust-456",
  "totalAmount": 99.99,
  "currency": "USD",
  "items": [...],
  "shippingAddress": {...},
  "billingAddress": {...}
}
  Pros: Self-contained, no lookups needed
  Cons: Larger messages, more coupling to schema
  Use when: Consumers need event data to process


BALANCED EVENT (Recommended):
{
  "eventType": "OrderCreated",
  "orderId": "ord-123",
  "customerId": "cust-456",
  "totalAmount": 99.99,
  "currency": "USD",
  "itemCount": 3,
  "createdAt": "2025-03-15T10:30:00Z"
}
  Include: Key business data most consumers need
  Exclude: Details only specific consumers need
  Reference: IDs that let specific consumers look up details
```

---

## Event Versioning Strategy

```
Version events from day one:

V1: Initial release
{
  "orderId": "ord-123",
  "amount": 99.99
}

V2: Add optional field (backward compatible)
{
  "orderId": "ord-123",
  "amount": 99.99,
  "currency": "USD"  // default: "USD"
}

V3: Add nullable field (backward compatible)
{
  "orderId": "ord-123",
  "amount": 99.99,
  "currency": "USD",
  "discountCode": null  // nullable, optional
}

Version tracking options:
  1. Schema Registry version (automatic)
  2. Version field in event header
  3. Event type includes version (OrderCreatedV2)
     ← NOT recommended (proliferates types)
```

---

## Event Catalog

```
Maintain an Event Catalog for your organization:

┌───────────────────────────────────────────────────────────┐
│                    EVENT CATALOG                          │
├───────────────────────────────────────────────────────────┤
│                                                           │
│  Order Domain                                             │
│  ├── OrderCreated (v3)     Owner: Order Team              │
│  │   Topic: order.events   Compat: FULL_TRANSITIVE        │
│  │   Consumers: Payment, Inventory, Analytics, Notif.     │
│  │                                                        │
│  ├── OrderUpdated (v2)     Owner: Order Team              │
│  │   Topic: order.events   Compat: FULL_TRANSITIVE        │
│  │   Consumers: Analytics, Notification                   │
│  │                                                        │
│  └── OrderCancelled (v1)   Owner: Order Team              │
│      Topic: order.events   Compat: FULL_TRANSITIVE        │
│      Consumers: Payment, Inventory, Notification          │
│                                                           │
│  Payment Domain                                           │
│  ├── PaymentReceived (v2)  Owner: Payment Team            │
│  │   Topic: payment.events Compat: FULL_TRANSITIVE        │
│  │   Consumers: Order, Accounting, Notification           │
│  │                                                        │
│  └── PaymentFailed (v1)    Owner: Payment Team            │
│      Topic: payment.events Compat: FULL_TRANSITIVE        │
│      Consumers: Order, Notification                       │
│                                                           │
└───────────────────────────────────────────────────────────┘

Tools for Event Catalogs:
  - EventCatalog (eventcatalog.dev) - open source
  - Confluent Stream Catalog
  - Custom wiki/documentation
```

---

## Cross-Team Event Governance

```
Governance Model:

1. EVENT OWNERSHIP:
   - Each event has ONE owner team
   - Owner team controls the schema
   - Owner team must not break consumers

2. CHANGE PROCESS:
   ┌─────────────────────────────────────────────┐
   │ 1. Propose schema change (PR/RFC)           │
   │ 2. Run compatibility check (automated CI)   │
   │ 3. Notify consuming teams                   │
   │ 4. Review period (1 week for breaking)      │
   │ 5. Merge and register schema                │
   │ 6. Deploy producer with new schema          │
   └─────────────────────────────────────────────┘

3. CONSUMER RESPONSIBILITIES:
   - Handle unknown fields gracefully
   - Use eventId for idempotency
   - Don't rely on field ordering
   - Subscribe to schema change notifications
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Events as commands | Tight coupling | Use past-tense fact names |
| No eventId | Can't deduplicate | Always include unique eventId |
| No correlationId | Can't trace flows | Propagate correlation across events |
| Too much data in events | Large messages, schema coupling | Keep events focused on key data |
| No versioning | Can't evolve safely | Version from V1 |
| No event catalog | Teams don't know what events exist | Maintain central catalog |
| Sharing domain internals | Coupling to implementation | Expose business concepts only |

---

## Best Practices

1. **Design events as public contracts** — they're your async API.
2. **Use past tense** — events describe what happened.
3. **Include enough context** — consumers shouldn't need to call back.
4. **Keep events focused** — one event per significant business occurrence.
5. **Version from the start** — easier than retrofitting later.
6. **Maintain an event catalog** — central source of truth.
7. **Review schema changes** — like API reviews, but for events.
8. **Use correlation IDs** — trace business flows across services.
9. **Make consumers tolerant** — ignore unknown fields, handle missing optional fields.
10. **Test with real data** — use production-like data to validate schemas.

---

## Interview Questions

### Q1: What's the difference between an event and a command in event-driven architecture?

**Answer**: An event records something that has already happened ("OrderCreated") and is published to any interested subscriber. It's a fact that can't be rejected. A command requests that something happen ("CreateOrder") and is sent to a specific handler. It can succeed or fail. Events enable loose coupling (many subscribers, publisher doesn't know them). Commands create point-to-point coupling (publisher must know the handler).

### Q2: Should events carry the full entity state or just the changed fields?

**Answer**: Neither extreme is ideal. Include key business data that most consumers need (order ID, customer, amount, timestamp) but not the entire aggregate state. For specific consumers that need more detail, they can look up by ID or subscribe to additional events. This "balanced event" approach minimizes message size while keeping events self-contained enough for most use cases.

### Q3: How do you handle event contract changes across multiple teams?

**Answer**: Establish an event governance model:
1. Each event has one owner team responsible for its schema.
2. Schema changes go through a review process (PR with compatibility test).
3. Use FULL_TRANSITIVE compatibility in Schema Registry to enforce rules.
4. Notify consuming teams of changes via an event catalog or Slack channel.
5. Give teams a migration window for significant changes.
6. Automate compatibility testing in CI — block incompatible changes from deploying.

---

*This concludes the Schema Management section. Next: [Testing Kafka Systems](../kafka-testing/01-testing-strategies-overview.md)*

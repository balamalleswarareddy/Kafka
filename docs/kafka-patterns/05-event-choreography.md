# Event Choreography - Decentralized Service Coordination

## Table of Contents
1. [Introduction](#introduction)
2. [What is Event Choreography?](#what-is-event-choreography)
3. [How It Works](#how-it-works)
4. [Architecture Patterns](#architecture-patterns)
5. [Spring Boot Implementation](#spring-boot-implementation)
6. [Event Design for Choreography](#event-design)
7. [Handling Failures](#handling-failures)
8. [Monitoring Choreographed Flows](#monitoring)
9. [When Choreography Breaks Down](#when-choreography-breaks-down)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Comparison with Orchestration](#comparison)
13. [Interview Questions](#interview-questions)

---

## Introduction

Event Choreography is a coordination pattern where services react to events autonomously, without a central orchestrator. Each service knows its own responsibilities: it listens for relevant events, performs its work, and publishes new events for others to consume. The overall business process emerges from these independent reactions.

---

## What is Event Choreography?

```
Choreography vs Orchestration Analogy:

ORCHESTRATION (Orchestra):
  ┌────────────────┐
  │   Conductor    │  ◄── Tells each musician what to play and when
  └───────┬────────┘
    ┌─────┼─────┬────────┐
    ▼     ▼     ▼        ▼
  Violin Cello Flute  Drums    ◄── Musicians follow conductor

CHOREOGRAPHY (Dance):
  No conductor!
  Each dancer knows their part and reacts to the music and
  other dancers' movements independently.

  Dancer A ──moves──► Dancer B sees it ──reacts──► Dancer C sees it ──reacts──►

In Kafka:
  Service A ──publishes event──► Service B consumes ──publishes event──► Service C consumes
  (No central coordinator; each service is autonomous)
```

---

## How It Works

```
Order Processing via Choreography:

Step 1: Customer places order
┌──────────┐
│  Order   │──── publishes: OrderCreated ────►
│ Service  │                                   │
└──────────┘                                   │
                                               ▼
Step 2: Payment service reacts               ┌──────────┐
                                             │ Payment  │
◄──── publishes: PaymentCompleted ───────────│ Service  │
│                                            └──────────┘
▼
Step 3: Inventory service reacts
┌──────────┐
│Inventory │──── publishes: StockReserved ───►
│ Service  │                                   │
└──────────┘                                   │
                                               ▼
Step 4: Shipping service reacts              ┌──────────┐
                                             │ Shipping │
◄──── publishes: ShipmentCreated ────────────│ Service  │
│                                            └──────────┘
▼
Step 5: Notification service reacts
┌──────────┐
│  Notif.  │──── sends email/SMS to customer
│ Service  │
└──────────┘

Key: No service tells another what to do.
     Each service reacts to events it cares about.
```

---

## Architecture Patterns

### Fan-Out Pattern

```
One event triggers multiple independent reactions:

                    ┌──────────────┐
              ┌────►│  Inventory   │ (reserve stock)
              │     └──────────────┘
              │     ┌──────────────┐
OrderCreated ─┼────►│  Analytics   │ (track conversion)
              │     └──────────────┘
              │     ┌──────────────┐
              ├────►│  Fraud Check │ (validate order)
              │     └──────────────┘
              │     ┌──────────────┐
              └────►│  Notif.      │ (send confirmation)
                    └──────────────┘

Each consumer is in a DIFFERENT consumer group,
so each gets a copy of the event.
```

### Event Chain Pattern

```
Events form a sequential chain:

OrderCreated ──► PaymentCompleted ──► StockReserved ──► ShipmentCreated
     │                  │                   │                  │
  Order Svc       Payment Svc        Inventory Svc       Shipping Svc
```

### Aggregation Pattern

```
Multiple events converge before action:

PaymentCompleted ──┐
                   ├──► Order Fulfillment Service
StockReserved ─────┘    (waits for BOTH before proceeding)

Implementation: Use a state machine or saga state tracking
to wait for all required events before proceeding.
```

---

## Spring Boot Implementation

### Event Publisher

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        Order order = Order.builder()
            .id(UUID.randomUUID().toString())
            .customerId(request.customerId())
            .items(request.items())
            .totalAmount(calculateTotal(request.items()))
            .status(OrderStatus.PENDING)
            .build();

        orderRepository.save(order);

        // Publish event — other services react autonomously
        kafkaTemplate.send("order.events", order.getId(),
            OrderCreatedEvent.builder()
                .orderId(order.getId())
                .customerId(order.getCustomerId())
                .totalAmount(order.getTotalAmount())
                .items(order.getItems())
                .correlationId(MDC.get("correlationId"))
                .timestamp(Instant.now())
                .build());

        return order;
    }
}
```

### Autonomous Reactor — Payment Service

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventHandler {

    private final PaymentService paymentService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "order.events",
        groupId = "payment-service",
        containerFactory = "kafkaListenerContainerFactory")
    public void onOrderCreated(OrderCreatedEvent event) {
        log.info("Payment reacting to OrderCreated: {}", event.orderId());

        try {
            PaymentResult result = paymentService.processPayment(
                event.customerId(), event.totalAmount());

            // Publish success event for others to react
            kafkaTemplate.send("payment.events", event.orderId(),
                PaymentCompletedEvent.builder()
                    .orderId(event.orderId())
                    .paymentId(result.paymentId())
                    .amount(event.totalAmount())
                    .correlationId(event.correlationId())
                    .timestamp(Instant.now())
                    .build());

        } catch (PaymentException e) {
            // Publish failure event for compensation
            kafkaTemplate.send("payment.events", event.orderId(),
                PaymentFailedEvent.builder()
                    .orderId(event.orderId())
                    .reason(e.getMessage())
                    .correlationId(event.correlationId())
                    .timestamp(Instant.now())
                    .build());
        }
    }
}
```

### Autonomous Reactor — Inventory Service

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryEventHandler {

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "payment.events",
        groupId = "inventory-service")
    public void onPaymentCompleted(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof PaymentCompletedEvent event) {
            log.info("Inventory reacting to PaymentCompleted: {}",
                event.orderId());

            try {
                inventoryService.reserveStock(event.orderId());

                kafkaTemplate.send("inventory.events", event.orderId(),
                    StockReservedEvent.builder()
                        .orderId(event.orderId())
                        .correlationId(event.correlationId())
                        .timestamp(Instant.now())
                        .build());

            } catch (InsufficientStockException e) {
                kafkaTemplate.send("inventory.events", event.orderId(),
                    StockReservationFailedEvent.builder()
                        .orderId(event.orderId())
                        .reason(e.getMessage())
                        .correlationId(event.correlationId())
                        .timestamp(Instant.now())
                        .build());
            }
        }
    }

    // Compensation: Release stock on order cancellation
    @KafkaListener(topics = "order.events",
        groupId = "inventory-compensation")
    public void onOrderCancelled(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof OrderCancelledEvent event) {
            inventoryService.releaseStock(event.orderId());
        }
    }
}
```

---

## Event Design for Choreography

### Good Event Design

```java
// Events should be self-contained and tell WHAT happened
public record OrderCreatedEvent(
    String eventId,          // Unique event identifier
    String orderId,          // Aggregate identifier
    String customerId,       // Who
    BigDecimal totalAmount,  // Key business data
    List<OrderItem> items,   // Essential details
    String correlationId,    // For tracing
    Instant timestamp        // When
) {}

// Events should NOT contain:
// - Implementation details (database IDs, internal states)
// - Commands (don't tell others what to do)
// - Entire aggregates (keep events lean)
```

### Event Naming Conventions

```
Good (past tense — describes what happened):
  OrderCreated
  PaymentCompleted
  StockReserved
  ShipmentDispatched

Bad (imperative — tells others what to do):
  ProcessPayment     ◄── This is a command, not an event
  ReserveStock       ◄── This couples the publisher to the consumer
  SendNotification   ◄── Events don't dictate actions
```

---

## Handling Failures

### Compensation via Events

```
When choreography needs to undo:

Happy path:
  OrderCreated → PaymentCompleted → StockReserved → ShipmentCreated

Failure at stock reservation:
  OrderCreated → PaymentCompleted → StockReservationFailed
                                          │
                                          ▼
  Payment Service listens → publishes PaymentRefunded
  Order Service listens   → publishes OrderCancelled
  
Each service independently compensates when it sees a failure event.
```

### Dead Letter Handling

```java
@Configuration
public class KafkaErrorConfig {

    @Bean
    public DefaultErrorHandler errorHandler(
            KafkaTemplate<String, Object> kafkaTemplate) {

        // After 3 retries, send to DLT
        DeadLetterPublishingRecoverer recoverer =
            new DeadLetterPublishingRecoverer(kafkaTemplate);

        DefaultErrorHandler handler = new DefaultErrorHandler(
            recoverer,
            new FixedBackOff(1000L, 3L));

        // Don't retry on deserialization errors
        handler.addNotRetryableExceptions(
            DeserializationException.class);

        return handler;
    }
}
```

---

## Monitoring Choreographed Flows

```
Challenge: No central view of the flow!

Solution: Distributed tracing with correlation IDs

Every event carries a correlationId:
  OrderCreated     {correlationId: "abc-123", ...}
  PaymentCompleted {correlationId: "abc-123", ...}
  StockReserved    {correlationId: "abc-123", ...}
  ShipmentCreated  {correlationId: "abc-123", ...}

Search logs by correlationId to see the full flow:
  grep "abc-123" across all services

Tools:
  - OpenTelemetry for distributed tracing
  - ELK stack for log aggregation
  - Custom dashboard for flow visualization
```

### Flow Tracking Service

```java
@Component
@Slf4j
public class FlowTracker {

    private final FlowStateRepository flowRepo;

    @KafkaListener(topics = {"order.events", "payment.events",
        "inventory.events", "shipping.events"},
        groupId = "flow-tracker")
    public void trackEvent(ConsumerRecord<String, Object> record) {
        String correlationId = extractCorrelationId(record);
        String eventType = record.value().getClass().getSimpleName();

        FlowState flow = flowRepo.findByCorrelationId(correlationId)
            .orElse(new FlowState(correlationId));

        flow.addStep(eventType, Instant.now());
        flow.checkCompletion(); // Detects stuck or completed flows
        flowRepo.save(flow);

        if (flow.isStuck()) {
            alertService.alert("Flow " + correlationId +
                " stuck at step: " + flow.getLastStep());
        }
    }
}
```

---

## When Choreography Breaks Down

```
Signs you need to switch to orchestration:

1. More than 4-5 services in a single flow
   → Becomes impossible to trace and debug

2. Complex conditional logic
   → "If payment fails AND stock is reserved AND it's a VIP customer..."

3. Frequent compensation failures
   → Too many services to coordinate independently

4. Business process changes frequently
   → Changing choreographed flows requires touching multiple services

5. Team can't answer: "What happens when X fails at step Y?"
   → The flow has become too implicit

Migration path:
  Start with choreography → Add flow tracking →
  When complexity grows → Introduce orchestrator for complex flows
  (Keep choreography for simple event-driven reactions)
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| No correlation ID | Can't trace flows | Propagate correlation ID in every event |
| Events as commands | Tight coupling | Use past-tense event names |
| Missing failure events | Silent failures | Every action should have success + failure events |
| No flow monitoring | Can't detect stuck flows | Build a flow tracker service |
| Cyclic event chains | Infinite loops | Design acyclic event flows |
| Too many services in a chain | Fragile, untraceable | Switch to orchestration for complex flows |

---

## Best Practices

1. **Use correlation IDs everywhere** — essential for tracing choreographed flows.
2. **Events describe facts, not commands** — "OrderCreated" not "ProcessPayment".
3. **Every service is idempotent** — handle duplicate events gracefully.
4. **Publish both success and failure events** — enable compensation.
5. **Build a flow tracker** — monitor end-to-end flow completion.
6. **Keep flows short** — max 4-5 steps in a choreographed chain.
7. **Document event flows** — maintain diagrams of who produces/consumes what.
8. **Test the full flow** — integration tests that cover happy + failure paths.

---

## Comparison with Orchestration

```
┌──────────────────┬───────────────────────┬─────────────────────────┐
│ Criteria         │ Choreography          │ Orchestration           │
├──────────────────┼───────────────────────┼─────────────────────────┤
│ Coordination     │ Decentralized         │ Centralized             │
│ Coupling         │ Very loose            │ Orchestrator knows all  │
│ Visibility       │ Poor (distributed)    │ Excellent (single view) │
│ Adding services  │ Easy (just subscribe) │ Update orchestrator     │
│ Error handling   │ Each service handles  │ Orchestrator handles    │
│ Complexity       │ Low (few services)    │ Low-Medium              │
│                  │ High (many services)  │ (always manageable)     │
│ Testing          │ Hard (full flow)      │ Easier (mock services)  │
│ Team autonomy    │ High                  │ Lower                   │
│ Debugging        │ Very hard             │ Easier                  │
└──────────────────┴───────────────────────┴─────────────────────────┘

Recommendation: Use BOTH in the same system
  - Choreography for simple reactions (notifications, analytics)
  - Orchestration for complex business processes (order fulfillment)
```

---

## Interview Questions

### Q1: How do you prevent infinite loops in event choreography?

**Answer**: 
1. **Design acyclic flows** — events should flow in one direction. If Service A reacts to Service B's event, Service B should NOT react to Service A's resulting event (or at least, not create a cycle).
2. **Use event types** — Service A publishes OrderCreated, Service B publishes PaymentCompleted. These are different event types. Only react to specific types.
3. **Idempotency checks** — if an event has already been processed (check by event ID), skip it.
4. **TTL on events** — include a "hop count" header and discard events that have been through too many services.

### Q2: How do you ensure all services eventually process an event in a choreographed system?

**Answer**: You don't guarantee it — that's the nature of eventual consistency. But you mitigate risk with:
1. **Dead letter topics** — failed events go to DLT for retry/investigation.
2. **Flow tracking** — a service that monitors events and detects incomplete flows.
3. **Alerting** — alert when a flow hasn't completed within expected time.
4. **Reconciliation jobs** — periodic jobs that check consistency between services.

### Q3: A new team wants to add a Loyalty Points service that awards points when an order is created. How do they integrate with your choreographed system?

**Answer**: This is where choreography shines! The new team simply:
1. Creates a consumer group `loyalty-service` that subscribes to `order.events`.
2. Listens for `OrderCreatedEvent` and awards points.
3. No existing services need to change — they don't even know the Loyalty service exists.
4. The new service publishes `PointsAwardedEvent` if other services need to react.

This is the core benefit of choreography: services can be added without modifying existing ones.

---

*Next: [06-cqrs-pattern.md](./06-cqrs-pattern.md) - CQRS with Kafka*

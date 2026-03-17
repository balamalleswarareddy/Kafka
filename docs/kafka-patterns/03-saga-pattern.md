# The Saga Pattern - Distributed Transactions with Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [The Problem: Distributed Transactions](#the-problem)
3. [What is a Saga?](#what-is-a-saga)
4. [Choreography vs Orchestration](#choreography-vs-orchestration)
5. [Choreography-Based Saga](#choreography-based-saga)
6. [Orchestration-Based Saga](#orchestration-based-saga)
7. [Compensation Logic](#compensation-logic)
8. [Spring Boot Implementation: Choreography](#choreography-implementation)
9. [Spring Boot Implementation: Orchestration](#orchestration-implementation)
10. [Error Handling and Edge Cases](#error-handling)
11. [Monitoring Sagas](#monitoring-sagas)
12. [Common Mistakes](#common-mistakes)
13. [Best Practices](#best-practices)
14. [Comparison](#comparison)
15. [Interview Questions](#interview-questions)

---

## Introduction

In a monolith, a single database transaction can span multiple tables and operations atomically. In microservices, each service owns its database — there is no shared transaction. The Saga pattern provides a way to maintain data consistency across services without distributed transactions (2PC).

---

## The Problem: Distributed Transactions

```
E-Commerce Order Flow (The Problem):

┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│  Order   │    │ Payment  │    │Inventory │    │ Shipping │
│ Service  │    │ Service  │    │ Service  │    │ Service  │
│  (DB1)   │    │  (DB2)   │    │  (DB3)   │    │  (DB4)   │
└──────────┘    └──────────┘    └──────────┘    └──────────┘

  In a monolith: BEGIN; INSERT order; charge card; reserve stock; COMMIT;
  
  In microservices: 
    1. Order Service: Create order         ── SUCCESS
    2. Payment Service: Charge card        ── SUCCESS
    3. Inventory Service: Reserve stock    ── FAILURE!
    
    Now what? Payment was already charged, but stock is unavailable.
    We need to COMPENSATE (refund the payment, cancel the order).
    
    This is what the Saga pattern does.
```

---

## What is a Saga?

A Saga is a sequence of local transactions where each transaction updates a single service's database and publishes an event/message to trigger the next step. If any step fails, compensating transactions are executed to undo the preceding steps.

```
Saga = Forward Steps + Compensation Steps

Forward (Happy Path):
  T1 ──► T2 ──► T3 ──► T4 ──► DONE!

Compensation (Failure at T3):
  T1 ──► T2 ──► T3 (FAIL!)
                  │
                  ▼
  C2 ◄── C1      (Compensate T2, then T1)
  
Where:
  T1 = Create Order
  T2 = Reserve Payment
  T3 = Reserve Inventory  (FAILS)
  C2 = Refund Payment
  C1 = Cancel Order
```

---

## Choreography vs Orchestration

```
┌─────────────────────────────────────────────────────────────────┐
│                    CHOREOGRAPHY                                 │
│                                                                 │
│  Each service listens for events and decides what to do.        │
│  No central coordinator. Services are fully autonomous.         │
│                                                                 │
│  Order ──event──► Payment ──event──► Inventory ──event──► Ship  │
│                                                                 │
│  Pros: Loose coupling, simple for few services                  │
│  Cons: Hard to track, no single view of saga state              │
├─────────────────────────────────────────────────────────────────┤
│                    ORCHESTRATION                                │
│                                                                 │
│  A central Saga Orchestrator tells each service what to do.     │
│  The orchestrator manages state and compensation.               │
│                                                                 │
│       ┌──────────────┐                                          │
│       │ Orchestrator │                                          │
│       └──────┬───────┘                                          │
│         ┌────┼────┬────┐                                        │
│         ▼    ▼    ▼    ▼                                        │
│      Order Payment Inv. Ship                                    │
│                                                                 │
│  Pros: Clear flow, easy to monitor, handles complex sagas       │
│  Cons: Single point of coordination, slightly more coupling     │
└─────────────────────────────────────────────────────────────────┘
```

---

## Choreography-Based Saga

### Order Saga — Happy Path

```
┌──────────┐  OrderCreated   ┌──────────┐  PaymentReserved  ┌──────────┐  StockReserved  ┌──────────┐
│  Order   │────────────────►│ Payment  │──────────────────►│Inventory │────────────────►│ Shipping │
│ Service  │                 │ Service  │                   │ Service  │                 │ Service  │
└──────────┘                 └──────────┘                   └──────────┘                 └──────────┘
                                                                                              │
                                                                                     ShipmentCreated
                                                                                              │
                                                                                              ▼
                                                                                     Order Completed!
```

### Order Saga — Failure Path

```
┌──────────┐  OrderCreated   ┌──────────┐  PaymentReserved  ┌──────────┐
│  Order   │────────────────►│ Payment  │──────────────────►│Inventory │
│ Service  │                 │ Service  │                   │ Service  │
└──────────┘                 └──────────┘                   └──────────┘
     ▲                            ▲                              │
     │                            │                        StockReservationFailed
     │  OrderCancelled       PaymentRefunded                     │
     │                            │                              │
     └────────────────────────────┴──────────────────────────────┘
     
Inventory fails ──► publishes StockReservationFailed
Payment listens ──► refunds and publishes PaymentRefunded
Order listens   ──► cancels order and publishes OrderCancelled
```

---

## Spring Boot Implementation: Choreography

### Event Definitions

```java
// Forward events
public record OrderCreatedEvent(String orderId, String customerId,
    BigDecimal amount, List<OrderItem> items, Instant timestamp) {}

public record PaymentReservedEvent(String orderId, String paymentId,
    BigDecimal amount, Instant timestamp) {}

public record StockReservedEvent(String orderId,
    Map<String, Integer> reservedItems, Instant timestamp) {}

public record ShipmentCreatedEvent(String orderId, String shipmentId,
    String trackingNumber, Instant timestamp) {}

// Compensation events
public record PaymentFailedEvent(String orderId, String reason,
    Instant timestamp) {}

public record StockReservationFailedEvent(String orderId, String reason,
    Instant timestamp) {}

public record PaymentRefundedEvent(String orderId, String paymentId,
    Instant timestamp) {}

public record OrderCancelledEvent(String orderId, String reason,
    Instant timestamp) {}
```

### Order Service (Saga Participant)

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderSagaParticipant {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    // Step 1: Create order and publish event
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        Order order = Order.builder()
            .customerId(request.customerId())
            .items(request.items())
            .totalAmount(calculateTotal(request.items()))
            .status(OrderStatus.PENDING)
            .build();

        order = orderRepository.save(order);

        kafkaTemplate.send("order.events", order.getId(),
            new OrderCreatedEvent(
                order.getId(),
                order.getCustomerId(),
                order.getTotalAmount(),
                order.getItems(),
                Instant.now()
            ));

        log.info("Saga started: Order {} created", order.getId());
        return order;
    }

    // Compensation: Cancel order when downstream fails
    @KafkaListener(topics = {"payment.failed", "stock.reservation.failed"})
    @Transactional
    public void handleOrderCancellation(ConsumerRecord<String, String> record) {
        String orderId = record.key();
        log.warn("Saga compensation: Cancelling order {}", orderId);

        Order order = orderRepository.findById(orderId)
            .orElseThrow();

        if (order.getStatus() == OrderStatus.CANCELLED) {
            log.info("Order {} already cancelled (idempotent)", orderId);
            return;
        }

        order.setStatus(OrderStatus.CANCELLED);
        order.setCancelledAt(Instant.now());
        order.setCancelReason("Downstream service failure: " + record.topic());
        orderRepository.save(order);

        kafkaTemplate.send("order.events", orderId,
            new OrderCancelledEvent(orderId, order.getCancelReason(),
                Instant.now()));
    }

    // Handle successful completion
    @KafkaListener(topics = "shipment.created")
    @Transactional
    public void handleOrderCompleted(ShipmentCreatedEvent event) {
        Order order = orderRepository.findById(event.orderId())
            .orElseThrow();

        order.setStatus(OrderStatus.COMPLETED);
        order.setCompletedAt(Instant.now());
        orderRepository.save(order);

        log.info("Saga completed: Order {} fulfilled", event.orderId());
    }
}
```

### Payment Service (Saga Participant)

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentSagaParticipant {

    private final PaymentRepository paymentRepository;
    private final PaymentGateway paymentGateway;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    // Forward step: Reserve payment
    @KafkaListener(topics = "order.events",
        containerFactory = "orderCreatedListenerFactory")
    @Transactional
    public void handleOrderCreated(OrderCreatedEvent event) {
        log.info("Payment saga step: Processing order {}", event.orderId());

        try {
            // Check idempotency
            if (paymentRepository.existsByOrderId(event.orderId())) {
                log.info("Payment already processed for order {}", event.orderId());
                return;
            }

            // Reserve funds
            PaymentResult result = paymentGateway.authorize(
                event.customerId(), event.amount());

            Payment payment = Payment.builder()
                .orderId(event.orderId())
                .customerId(event.customerId())
                .amount(event.amount())
                .paymentId(result.getPaymentId())
                .status(PaymentStatus.RESERVED)
                .build();

            paymentRepository.save(payment);

            kafkaTemplate.send("payment.events", event.orderId(),
                new PaymentReservedEvent(
                    event.orderId(), result.getPaymentId(),
                    event.amount(), Instant.now()));

        } catch (InsufficientFundsException e) {
            kafkaTemplate.send("payment.failed", event.orderId(),
                new PaymentFailedEvent(
                    event.orderId(), "Insufficient funds", Instant.now()));
        }
    }

    // Compensation step: Refund payment
    @KafkaListener(topics = "stock.reservation.failed")
    @Transactional
    public void handleStockFailed(StockReservationFailedEvent event) {
        log.warn("Payment compensation: Refunding order {}", event.orderId());

        Payment payment = paymentRepository.findByOrderId(event.orderId())
            .orElse(null);

        if (payment == null || payment.getStatus() == PaymentStatus.REFUNDED) {
            return; // Idempotent
        }

        paymentGateway.refund(payment.getPaymentId());
        payment.setStatus(PaymentStatus.REFUNDED);
        payment.setRefundedAt(Instant.now());
        paymentRepository.save(payment);

        kafkaTemplate.send("payment.events", event.orderId(),
            new PaymentRefundedEvent(
                event.orderId(), payment.getPaymentId(), Instant.now()));
    }
}
```

---

## Orchestration-Based Saga

### Saga Orchestrator

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderSagaOrchestrator {

    private final SagaStateRepository sagaStateRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    // Define saga steps
    private static final List<SagaStep> STEPS = List.of(
        new SagaStep("RESERVE_PAYMENT", "payment.commands",
                     "REFUND_PAYMENT", "payment.commands"),
        new SagaStep("RESERVE_STOCK", "inventory.commands",
                     "RELEASE_STOCK", "inventory.commands"),
        new SagaStep("CREATE_SHIPMENT", "shipping.commands",
                     "CANCEL_SHIPMENT", "shipping.commands")
    );

    // Start the saga
    @Transactional
    public String startSaga(CreateOrderRequest request) {
        SagaState saga = SagaState.builder()
            .sagaId(UUID.randomUUID().toString())
            .orderId(request.orderId())
            .currentStep(0)
            .status(SagaStatus.STARTED)
            .data(serializeRequest(request))
            .build();

        sagaStateRepository.save(saga);

        // Execute first step
        executeStep(saga, 0);

        return saga.getSagaId();
    }

    // Handle step completion
    @KafkaListener(topics = "saga.replies")
    @Transactional
    public void handleReply(SagaReplyEvent reply) {
        SagaState saga = sagaStateRepository.findBySagaId(reply.sagaId())
            .orElseThrow();

        if (reply.success()) {
            // Move to next step
            int nextStep = saga.getCurrentStep() + 1;

            if (nextStep >= STEPS.size()) {
                // Saga completed successfully
                saga.setStatus(SagaStatus.COMPLETED);
                sagaStateRepository.save(saga);
                log.info("Saga {} completed successfully", saga.getSagaId());
                return;
            }

            saga.setCurrentStep(nextStep);
            sagaStateRepository.save(saga);
            executeStep(saga, nextStep);

        } else {
            // Step failed — start compensation
            log.warn("Saga {} step {} failed. Starting compensation.",
                saga.getSagaId(), saga.getCurrentStep());
            saga.setStatus(SagaStatus.COMPENSATING);
            sagaStateRepository.save(saga);
            compensate(saga);
        }
    }

    private void executeStep(SagaState saga, int stepIndex) {
        SagaStep step = STEPS.get(stepIndex);
        SagaCommand command = new SagaCommand(
            saga.getSagaId(),
            step.commandType(),
            saga.getData()
        );

        kafkaTemplate.send(step.commandTopic(), saga.getOrderId(), command);
        log.info("Saga {} executing step {}: {}",
            saga.getSagaId(), stepIndex, step.commandType());
    }

    private void compensate(SagaState saga) {
        // Compensate all completed steps in reverse order
        for (int i = saga.getCurrentStep() - 1; i >= 0; i--) {
            SagaStep step = STEPS.get(i);
            SagaCommand compensation = new SagaCommand(
                saga.getSagaId(),
                step.compensationType(),
                saga.getData()
            );

            kafkaTemplate.send(step.compensationTopic(),
                saga.getOrderId(), compensation);
            log.info("Saga {} compensating step {}: {}",
                saga.getSagaId(), i, step.compensationType());
        }

        saga.setStatus(SagaStatus.COMPENSATED);
        sagaStateRepository.save(saga);
    }
}
```

### Saga State Entity

```java
@Entity
@Table(name = "saga_state")
public class SagaState {

    @Id
    private String sagaId;
    private String orderId;
    private int currentStep;

    @Enumerated(EnumType.STRING)
    private SagaStatus status;

    @Column(columnDefinition = "jsonb")
    private String data;

    private Instant createdAt = Instant.now();
    private Instant updatedAt;
    private Instant completedAt;

    // Getters, setters, builder...
}

public enum SagaStatus {
    STARTED, PROCESSING, COMPENSATING, COMPENSATED, COMPLETED, FAILED
}
```

---

## Compensation Logic

```
Compensation Rules:

1. Compensations are NOT rollbacks — they are "semantic undo"
   ┌──────────────────────────────────────────────────┐
   │  Forward: Charge $100    │  Compensate: Refund $100  │
   │  Forward: Ship item      │  Compensate: Return item  │
   │  Forward: Reserve seat   │  Compensate: Release seat │
   │  Forward: Send email     │  Compensate: Send apology │
   └──────────────────────────────────────────────────┘

2. Compensations must be IDEMPOTENT
   (Can be executed multiple times safely)

3. Compensations must ALWAYS SUCCEED
   (Use retries, manual intervention queue as last resort)

4. Some actions are NOT compensatable
   ┌──────────────────────────────────────────────────┐
   │  Sent SMS?     → Can't unsend (send correction)  │
   │  Printed doc?  → Can't unprint                   │
   │  API call?     → May or may not support reversal  │
   └──────────────────────────────────────────────────┘
   Plan for these in your saga design.
```

---

## Error Handling and Edge Cases

### Timeout Handling

```java
@Component
@RequiredArgsConstructor
public class SagaTimeoutChecker {

    private final SagaStateRepository sagaRepo;
    private final OrderSagaOrchestrator orchestrator;

    @Scheduled(fixedDelay = 30_000) // Check every 30 seconds
    public void checkTimeouts() {
        Instant timeout = Instant.now().minus(5, ChronoUnit.MINUTES);

        List<SagaState> stuckSagas = sagaRepo
            .findByStatusInAndUpdatedAtBefore(
                List.of(SagaStatus.STARTED, SagaStatus.PROCESSING),
                timeout);

        for (SagaState saga : stuckSagas) {
            log.warn("Saga {} timed out at step {}. Compensating.",
                saga.getSagaId(), saga.getCurrentStep());
            saga.setStatus(SagaStatus.COMPENSATING);
            orchestrator.compensate(saga);
        }
    }
}
```

### Handling Compensation Failures

```java
// If compensation itself fails, retry with exponential backoff
// Last resort: put in manual intervention queue
@KafkaListener(topics = "compensation.failed")
public void handleCompensationFailure(CompensationFailedEvent event) {
    if (event.retryCount() < MAX_RETRIES) {
        // Schedule retry with backoff
        retryScheduler.schedule(event, calculateBackoff(event.retryCount()));
    } else {
        // Manual intervention required
        manualInterventionQueue.add(event);
        alertingService.alert(
            "CRITICAL: Saga compensation failed after " + MAX_RETRIES +
            " retries. Saga: " + event.sagaId());
    }
}
```

---

## Monitoring Sagas

```
Key Metrics to Track:

┌────────────────────────────┬──────────────────────────────────┐
│ Metric                     │ Alert Threshold                  │
├────────────────────────────┼──────────────────────────────────┤
│ saga_duration_seconds      │ p99 > 30 seconds                 │
│ saga_failure_rate          │ > 5% of sagas fail               │
│ saga_compensation_count    │ Trending upward                  │
│ saga_stuck_count           │ Any saga stuck > 5 minutes       │
│ saga_step_duration         │ Any step > 10 seconds            │
│ compensation_failure_count │ Any > 0 (critical)               │
└────────────────────────────┴──────────────────────────────────┘
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| No idempotency in participants | Duplicate processing on retry | Use event ID for dedup |
| Missing timeout detection | Sagas hang forever | Implement timeout checker |
| Non-idempotent compensations | Double refunds, etc. | Make compensations idempotent |
| No saga state persistence | Lost saga progress on crash | Persist state to DB |
| Ignoring partial failures | Inconsistent state across services | Always compensate all completed steps |
| Tight coupling in choreography | Service changes break others | Use well-defined event contracts |

---

## Best Practices

1. **Make all participants idempotent** — both forward and compensation steps.
2. **Persist saga state** — survive crashes and restarts.
3. **Use correlation IDs** — trace the entire saga across services.
4. **Implement timeouts** — detect and handle stuck sagas.
5. **Design compensations carefully** — not all actions can be reversed.
6. **Start with choreography** — move to orchestration when complexity grows.
7. **Monitor saga metrics** — duration, failure rate, compensation rate.
8. **Test failure scenarios** — kill services mid-saga, test compensation flows.

---

## Comparison

```
┌────────────────────┬──────────────────┬─────────────────────┐
│ Aspect             │ Choreography     │ Orchestration       │
├────────────────────┼──────────────────┼─────────────────────┤
│ Coupling           │ Loose            │ Moderate            │
│ Complexity (few)   │ Low              │ Medium              │
│ Complexity (many)  │ Very High        │ Medium              │
│ Visibility         │ Poor             │ Excellent           │
│ Testing            │ Hard             │ Easier              │
│ Single point of    │ No               │ Orchestrator        │
│ failure            │                  │ (mitigate with HA)  │
│ Team autonomy      │ High             │ Lower               │
│ When to use        │ 2-4 services,    │ 4+ services,        │
│                    │ simple flows     │ complex flows       │
└────────────────────┴──────────────────┴─────────────────────┘
```

---

## Interview Questions

### Q1: What is the difference between a Saga and a distributed transaction (2PC)?

**Answer**: 2PC (Two-Phase Commit) uses a coordinator to ensure ALL participants commit or ALL rollback atomically. It provides strong consistency but is slow, blocking, and fragile. Sagas provide eventual consistency through a sequence of local transactions with compensating actions for failures. Sagas are more available and performant but require careful compensation design and acceptance of temporary inconsistency.

### Q2: How do you handle a saga where one compensation step fails?

**Answer**: Compensation failures are the hardest part of sagas. Strategies:
1. **Retry with exponential backoff** — most failures are transient.
2. **Dead letter queue for failed compensations** — for manual review.
3. **Alerting** — immediately notify operations team.
4. **Eventual reconciliation** — scheduled jobs to detect and fix inconsistencies.
5. **Design compensations to be idempotent** — so retries are always safe.

### Q3: In an e-commerce system, the order saga involves Order, Payment, Inventory, and Shipping. The inventory step fails. Walk through the compensation flow.

**Answer**:
1. Inventory Service publishes `StockReservationFailed` event.
2. Payment Service listens, refunds the reserved amount, publishes `PaymentRefunded`.
3. Order Service listens to `StockReservationFailed`, marks order as `CANCELLED`.
4. Customer is notified of the cancellation.
5. All services log the saga failure with the correlation ID for debugging.
6. The entire compensation happens asynchronously — there's a brief window where the system is inconsistent, which is acceptable in an eventually consistent system.

---

*Next: [04-event-sourcing.md](./04-event-sourcing.md) - Event Sourcing with Kafka*

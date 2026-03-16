# Circuit Breakers for Kafka Applications

## Table of Contents
1. [Introduction](#introduction)
2. [Why Circuit Breakers with Kafka](#why-circuit-breakers)
3. [Circuit Breaker States](#circuit-breaker-states)
4. [Implementation Patterns](#implementation-patterns)
5. [Consumer-Side Circuit Breaker](#consumer-side-circuit-breaker)
6. [Spring Boot with Resilience4j](#spring-boot-resilience4j)
7. [Kafka-Specific Patterns](#kafka-specific-patterns)
8. [Common Mistakes](#common-mistakes)
9. [Interview Questions](#interview-questions)

---

## Introduction

The circuit breaker pattern prevents a Kafka consumer from repeatedly calling a failing external service, allowing the service time to recover while the consumer handles the situation gracefully.

---

## Why Circuit Breakers with Kafka

```
Problem Without Circuit Breaker:

Message → Consumer → External DB (DOWN!)
  ↓ Fail → Retry → External DB (DOWN!)
  ↓ Fail → Retry → External DB (DOWN!)
  ↓ Fail → DLQ
  
Next Message → Consumer → External DB (STILL DOWN!)
  ↓ Fail → Retry → ...
  
Result: Every message goes through full retry cycle before DLQ
  1000 messages × 3 retries × 5s backoff = 4+ hours to drain queue!
  
With Circuit Breaker:
  First few messages: Detect DB is down → OPEN circuit
  Remaining messages: Immediately pause/DLQ → don't waste time
  Circuit checks DB periodically: DB up? → CLOSE circuit → resume
```

---

## Circuit Breaker States

```
Circuit Breaker State Machine:

     ┌──────────────────────────────────────────┐
     │              CLOSED                       │
     │  (Normal operation)                       │
     │  All calls pass through                   │
     │  Counting failures                        │
     └─────────────┬────────────────────────────┘
                   │ Failure threshold exceeded
                   ▼
     ┌──────────────────────────────────────────┐
     │               OPEN                        │
     │  (Protecting the system)                  │
     │  All calls rejected immediately           │
     │  Waiting for reset timeout                │
     └─────────────┬────────────────────────────┘
                   │ Reset timeout elapsed
                   ▼
     ┌──────────────────────────────────────────┐
     │           HALF_OPEN                       │
     │  (Testing recovery)                       │
     │  Allow limited calls through              │
     │  If success → CLOSED                      │
     │  If failure → OPEN                        │
     └──────────────────────────────────────────┘

Configuration:
  failureThreshold: 5     (5 failures → OPEN)
  resetTimeout: 30s       (wait 30s before testing)
  halfOpenCalls: 3        (allow 3 test calls)
  successThreshold: 2     (2 successes → CLOSED)
```

---

## Implementation Patterns

### Pattern: Pause Consumer When Circuit Opens

```java
@Component
public class CircuitBreakerConsumer {
    
    private final CircuitBreaker circuitBreaker;
    
    @Autowired
    private KafkaListenerEndpointRegistry registry;

    public CircuitBreakerConsumer() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
            .failureRateThreshold(50)           // 50% failure rate
            .waitDurationInOpenState(Duration.ofSeconds(30))
            .slidingWindowSize(10)
            .permittedNumberOfCallsInHalfOpenState(3)
            .build();
        
        this.circuitBreaker = CircuitBreaker.of("external-service", config);
        
        // Listen for state changes
        circuitBreaker.getEventPublisher()
            .onStateTransition(event -> {
                switch (event.getStateTransition()) {
                    case CLOSED_TO_OPEN -> pauseConsumer();
                    case OPEN_TO_HALF_OPEN -> resumeConsumer();
                    case HALF_OPEN_TO_CLOSED -> resumeConsumer();
                    case HALF_OPEN_TO_OPEN -> pauseConsumer();
                }
            });
    }

    @KafkaListener(id = "orderConsumer", topics = "orders")
    public void process(Order order) {
        circuitBreaker.executeRunnable(() -> {
            externalService.process(order);
        });
    }

    private void pauseConsumer() {
        log.warn("Circuit OPEN - pausing consumer");
        MessageListenerContainer container = 
            registry.getListenerContainer("orderConsumer");
        if (container != null) container.pause();
    }

    private void resumeConsumer() {
        log.info("Circuit recovering - resuming consumer");
        MessageListenerContainer container = 
            registry.getListenerContainer("orderConsumer");
        if (container != null) container.resume();
    }
}
```

---

## Spring Boot with Resilience4j

### Configuration

```yaml
# application.yml
resilience4j:
  circuitbreaker:
    instances:
      orderService:
        failure-rate-threshold: 50
        wait-duration-in-open-state: 30s
        sliding-window-size: 10
        permitted-number-of-calls-in-half-open-state: 3
        minimum-number-of-calls: 5
        register-health-indicator: true
```

### Consumer with Resilience4j

```java
@Service
public class ResilientOrderProcessor {

    @Autowired
    private OrderRepository orderRepository;

    @CircuitBreaker(name = "orderService", fallbackMethod = "processFallback")
    @Retry(name = "orderService", fallbackMethod = "processFallback")
    public void processOrder(Order order) {
        orderRepository.save(order);
        externalPaymentService.charge(order);
    }

    public void processFallback(Order order, Exception e) {
        log.warn("Circuit breaker fallback for order {}: {}", 
            order.getId(), e.getMessage());
        // Store for later retry
        pendingOrderRepository.save(order);
    }
}

@Component
public class OrderKafkaConsumer {

    @Autowired
    private ResilientOrderProcessor processor;

    @KafkaListener(topics = "orders", groupId = "resilient-group")
    public void consume(Order order, Acknowledgment ack) {
        try {
            processor.processOrder(order);
            ack.acknowledge();
        } catch (CallNotPermittedException e) {
            // Circuit is open - don't ack, let it retry later
            log.warn("Circuit breaker open, will retry order {}", order.getId());
            ack.nack(Duration.ofSeconds(30)); // Retry after 30s
        }
    }
}
```

---

## Kafka-Specific Patterns

### Pattern: Partition-Level Circuit Breaker

```java
// Separate circuit breaker per partition/dependency
@Component
public class PartitionCircuitBreaker {
    
    private final Map<String, CircuitBreaker> breakers = new ConcurrentHashMap<>();
    
    public CircuitBreaker getBreaker(String dependency) {
        return breakers.computeIfAbsent(dependency, key ->
            CircuitBreaker.of(key, CircuitBreakerConfig.custom()
                .failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(30))
                .slidingWindowSize(10)
                .build()));
    }
    
    @KafkaListener(topics = "orders", groupId = "partition-cb-group")
    public void process(Order order, Acknowledgment ack) {
        String dependency = determineDependency(order); // e.g., "payment-us", "payment-eu"
        CircuitBreaker cb = getBreaker(dependency);
        
        try {
            cb.executeRunnable(() -> processOrder(order));
            ack.acknowledge();
        } catch (CallNotPermittedException e) {
            ack.nack(Duration.ofSeconds(10));
        }
    }
}
```

---

## Common Mistakes

### Mistake 1: No Circuit Breaker for External Calls

```java
// BAD: Direct external call from consumer
@KafkaListener(topics = "orders")
public void process(Order order) {
    httpClient.post("http://payment-service/charge", order);
    // If payment-service is down: retry storm!
}

// GOOD: Wrap in circuit breaker
@CircuitBreaker(name = "paymentService")
public void process(Order order) {
    httpClient.post("http://payment-service/charge", order);
}
```

---

## Interview Questions

### Q1: Why use a circuit breaker with Kafka consumers?

**Answer:**
Without a circuit breaker, when an external dependency fails, every consumed message goes through the full retry cycle before going to DLQ. This wastes time and resources, creates a massive processing backlog, and can overwhelm the failing service with retry requests. A circuit breaker detects the failure pattern quickly and either pauses the consumer or fast-fails, giving the dependency time to recover. Once recovery is detected, normal processing resumes automatically.

### Q2: How would you combine circuit breakers with Kafka consumer pause/resume?

**Answer:**
Register a state transition listener on the circuit breaker. When the circuit opens, call `container.pause()` on the `MessageListenerContainer` — this stops fetching new records while maintaining group membership (no rebalance). When the circuit transitions to half-open, call `container.resume()` to allow test calls through. If those succeed and the circuit closes, processing resumes normally. If they fail, the circuit reopens and the consumer pauses again. This prevents DLQ flooding during outages.

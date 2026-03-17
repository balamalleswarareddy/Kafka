# Testing Kafka Consumers

## Table of Contents
1. [Introduction](#introduction)
2. [Unit Testing Consumer Logic](#unit-testing)
3. [Component Testing with @EmbeddedKafka](#component-testing)
4. [Testing Deserialization](#testing-deserialization)
5. [Testing Idempotency](#testing-idempotency)
6. [Testing Error Handling](#testing-error-handling)
7. [Testing Consumer Groups](#testing-consumer-groups)
8. [Testing Offset Management](#testing-offsets)
9. [Async Testing Patterns](#async-patterns)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Consumer testing is the most critical aspect of Kafka testing. While producers can be verified by inspecting sent records, consumers have side effects: database writes, API calls, event publishing. Testing consumers requires verifying both the consumption mechanics and the business logic that follows.

---

## Unit Testing Consumer Logic

### Separate Business Logic from Kafka Infrastructure

```java
// GOOD: Business logic in a separate service (easily testable)
@Service
@RequiredArgsConstructor
public class OrderProcessingService {

    private final PaymentService paymentService;
    private final InventoryService inventoryService;
    private final IdempotencyStore idempotencyStore;

    public void processOrderCreated(OrderCreatedEvent event) {
        // Idempotency check
        if (idempotencyStore.isProcessed(event.eventId())) {
            return;
        }

        // Business logic
        paymentService.reservePayment(
            event.orderId(), event.customerId(), event.totalAmount());
        inventoryService.reserveStock(event.orderId(), event.items());

        idempotencyStore.markProcessed(event.eventId());
    }
}

// Kafka listener is thin — just delegates
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final OrderProcessingService processingService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "order.events", groupId = "payment-service")
    public void onMessage(ConsumerRecord<String, String> record) {
        OrderCreatedEvent event = objectMapper.readValue(
            record.value(), OrderCreatedEvent.class);
        processingService.processOrderCreated(event);
    }
}
```

### Unit Test (No Kafka Needed)

```java
@ExtendWith(MockitoExtension.class)
class OrderProcessingServiceTest {

    @Mock private PaymentService paymentService;
    @Mock private InventoryService inventoryService;
    @Mock private IdempotencyStore idempotencyStore;

    @InjectMocks
    private OrderProcessingService service;

    @Test
    void shouldProcessNewOrder() {
        // Given
        when(idempotencyStore.isProcessed("evt-123")).thenReturn(false);

        OrderCreatedEvent event = new OrderCreatedEvent(
            "evt-123", "ord-456", "cust-789",
            BigDecimal.valueOf(99.99),
            List.of(new OrderItem("prod-1", 2)),
            Instant.now());

        // When
        service.processOrderCreated(event);

        // Then
        verify(paymentService).reservePayment(
            "ord-456", "cust-789", BigDecimal.valueOf(99.99));
        verify(inventoryService).reserveStock(
            "ord-456", event.items());
        verify(idempotencyStore).markProcessed("evt-123");
    }

    @Test
    void shouldSkipDuplicateEvent() {
        // Given — already processed
        when(idempotencyStore.isProcessed("evt-duplicate")).thenReturn(true);

        OrderCreatedEvent event = new OrderCreatedEvent(
            "evt-duplicate", "ord-456", "cust-789",
            BigDecimal.valueOf(99.99), List.of(), Instant.now());

        // When
        service.processOrderCreated(event);

        // Then — no processing occurred
        verify(paymentService, never()).reservePayment(
            anyString(), anyString(), any());
        verify(inventoryService, never()).reserveStock(
            anyString(), anyList());
    }

    @Test
    void shouldHandlePaymentFailure() {
        when(idempotencyStore.isProcessed(anyString())).thenReturn(false);
        doThrow(new PaymentException("Insufficient funds"))
            .when(paymentService).reservePayment(
                anyString(), anyString(), any());

        OrderCreatedEvent event = new OrderCreatedEvent(
            "evt-fail", "ord-456", "cust-789",
            BigDecimal.valueOf(99.99), List.of(), Instant.now());

        assertThatThrownBy(() -> service.processOrderCreated(event))
            .isInstanceOf(PaymentException.class);

        // Should NOT be marked as processed on failure
        verify(idempotencyStore, never()).markProcessed(anyString());
    }
}
```

---

## Component Testing with @EmbeddedKafka

```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"order.events"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest",
    "spring.kafka.consumer.group-id=test-consumer"
})
class OrderEventListenerTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockBean
    private PaymentService paymentService;

    @MockBean
    private InventoryService inventoryService;

    @Test
    void shouldConsumeAndProcessOrderEvent() throws Exception {
        // Given
        String event = """
            {
                "eventId": "evt-001",
                "orderId": "ord-001",
                "customerId": "cust-001",
                "totalAmount": 150.00,
                "items": [{"productId": "prod-1", "quantity": 3}],
                "timestamp": "2025-03-15T10:30:00Z"
            }
            """;

        // When — publish to topic
        kafkaTemplate.send("order.events", "ord-001", event).get();

        // Then — consumer should process asynchronously
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> {
                verify(paymentService).reservePayment(
                    eq("ord-001"), eq("cust-001"),
                    eq(BigDecimal.valueOf(150.00)));
            });
    }

    @Test
    void shouldConsumeMultipleMessages() throws Exception {
        for (int i = 0; i < 5; i++) {
            String event = String.format("""
                {"eventId": "evt-%d", "orderId": "ord-%d",
                 "customerId": "cust-1", "totalAmount": %d.00,
                 "items": [], "timestamp": "2025-03-15T10:30:00Z"}
                """, i, i, (i + 1) * 10);

            kafkaTemplate.send("order.events", "ord-" + i, event).get();
        }

        await().atMost(Duration.ofSeconds(15))
            .untilAsserted(() -> {
                verify(paymentService, times(5)).reservePayment(
                    anyString(), anyString(), any());
            });
    }
}
```

---

## Testing Idempotency

```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"order.events"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class IdempotencyTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private OrderRepository orderRepository;

    @Test
    void shouldProcessDuplicateMessageOnlyOnce() throws Exception {
        String event = """
            {"eventId": "evt-idempotent-001", "orderId": "ord-idem-001",
             "customerId": "cust-1", "totalAmount": 99.99,
             "items": [], "timestamp": "2025-03-15T10:30:00Z"}
            """;

        // Send same message 3 times
        kafkaTemplate.send("order.events", "ord-idem-001", event).get();
        kafkaTemplate.send("order.events", "ord-idem-001", event).get();
        kafkaTemplate.send("order.events", "ord-idem-001", event).get();

        // Wait for processing
        await().atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofMillis(500))
            .untilAsserted(() -> {
                // Only ONE record should exist in the database
                List<Order> orders = orderRepository
                    .findByExternalEventId("evt-idempotent-001");
                assertThat(orders).hasSize(1);
            });
    }
}
```

---

## Testing Error Handling

```java
@Test
void shouldRetryTransientErrors() throws Exception {
    AtomicInteger callCount = new AtomicInteger(0);

    doAnswer(invocation -> {
        if (callCount.incrementAndGet() <= 2) {
            throw new RuntimeException("Transient DB error");
        }
        return null; // Success on 3rd call
    }).when(paymentService).reservePayment(
        anyString(), anyString(), any());

    String event = """
        {"eventId": "evt-retry", "orderId": "ord-retry",
         "customerId": "cust-1", "totalAmount": 50.00,
         "items": [], "timestamp": "2025-03-15T10:30:00Z"}
        """;

    kafkaTemplate.send("order.events", "ord-retry", event).get();

    await().atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> {
            assertThat(callCount.get()).isGreaterThanOrEqualTo(3);
            verify(paymentService, atLeast(3)).reservePayment(
                eq("ord-retry"), anyString(), any());
        });
}

@Test
void shouldSendToDLTAfterMaxRetries() throws Exception {
    // Always fail
    doThrow(new RuntimeException("Permanent failure"))
        .when(paymentService).reservePayment(
            anyString(), anyString(), any());

    String event = """
        {"eventId": "evt-dlt", "orderId": "ord-dlt",
         "customerId": "cust-1", "totalAmount": 50.00,
         "items": [], "timestamp": "2025-03-15T10:30:00Z"}
        """;

    kafkaTemplate.send("order.events", "ord-dlt", event).get();

    // Verify message lands in DLT
    Consumer<String, String> dltConsumer = createTestConsumer(
        "dlt-verify-group");
    embeddedKafka.consumeFromAnEmbeddedTopic(
        dltConsumer, "order.events.DLT");

    await().atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> {
            ConsumerRecords<String, String> records =
                dltConsumer.poll(Duration.ofMillis(100));
            assertThat(records.count()).isGreaterThan(0);
        });

    dltConsumer.close();
}
```

---

## Async Testing Patterns

### Using Awaitility (Recommended)

```java
// Basic wait
await().atMost(Duration.ofSeconds(10))
    .untilAsserted(() -> {
        verify(service).process(any());
    });

// With polling interval
await().atMost(Duration.ofSeconds(10))
    .pollInterval(Duration.ofMillis(200))
    .untilAsserted(() -> {
        assertThat(repository.count()).isEqualTo(5);
    });

// Wait for a condition
await().atMost(Duration.ofSeconds(10))
    .until(() -> repository.findById("ord-123").isPresent());

// With alias for better error messages
await("waiting for order processing")
    .atMost(Duration.ofSeconds(10))
    .untilAsserted(() -> {
        Order order = repository.findById("ord-123").orElseThrow();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    });
```

### Using CountDownLatch

```java
@Test
void shouldProcessAllMessages() throws Exception {
    int messageCount = 10;
    CountDownLatch latch = new CountDownLatch(messageCount);

    // Configure consumer to count down
    doAnswer(inv -> { latch.countDown(); return null; })
        .when(paymentService).reservePayment(
            anyString(), anyString(), any());

    // Send messages
    for (int i = 0; i < messageCount; i++) {
        kafkaTemplate.send("order.events", "key-" + i,
            createEvent(i)).get();
    }

    // Wait for all to be processed
    boolean completed = latch.await(30, TimeUnit.SECONDS);
    assertThat(completed)
        .withFailMessage("Not all messages processed within timeout")
        .isTrue();
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Testing Kafka infra in unit tests | Slow, brittle | Separate logic from listener |
| No idempotency testing | Duplicate processing bugs | Test with duplicate messages |
| Using Thread.sleep | Slow, flaky | Use Awaitility |
| Not testing DLT flow | Silent message loss in prod | Verify DLT receives failures |
| Not testing ordering | Business logic errors | Verify per-key ordering |
| Tight coupling to Kafka in service | Hard to test | Thin listener + service pattern |

---

## Best Practices

1. **Separate business logic from Kafka listener** — thin listener delegates to a service.
2. **Unit test the service** — fast, no infrastructure needed.
3. **Component test the listener** — @EmbeddedKafka for integration.
4. **Test idempotency explicitly** — send duplicates, verify single processing.
5. **Test error paths** — transient errors, permanent failures, DLT.
6. **Use Awaitility** — never `Thread.sleep()`.
7. **Test with realistic data** — use production-like events.
8. **Test consumer group behavior** — rebalance, concurrent processing.

---

## Interview Questions

### Q1: How do you test that a Kafka consumer is idempotent?

**Answer**: Send the same message (with the same event ID) to the topic multiple times. Then verify that the side effect (database write, API call) occurred only once. For database assertions, query for records with that event ID and assert count is 1. For mock-based assertions, use `verify(service, times(1)).process(event)`. This is one of the most important consumer tests because at-least-once delivery means duplicates WILL happen in production.

### Q2: What is the "thin listener" pattern and why is it important for testing?

**Answer**: The thin listener pattern separates the Kafka `@KafkaListener` method from the business logic. The listener only deserializes the message and delegates to a service. This means the service can be unit tested without Kafka (fast, simple) while the listener is integration tested with @EmbeddedKafka (verifies consumption). This separation makes tests 10x faster and more maintainable.

### Q3: How do you test that a consumer correctly handles message ordering?

**Answer**: Send multiple messages with the same key (ensures same partition). Then verify that the consumer processes them in order. For example, send OrderCreated, PaymentReceived, OrderShipped for the same orderId. Assert that the final state reflects all three events applied in sequence. With Awaitility, wait for the final state and then verify the intermediate state transitions occurred correctly.

---

*Next: [06-integration-testing-patterns.md](./06-integration-testing-patterns.md) - Integration Testing Patterns*

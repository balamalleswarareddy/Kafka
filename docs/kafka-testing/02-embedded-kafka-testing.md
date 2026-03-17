# Embedded Kafka Testing with @EmbeddedKafka

## Table of Contents
1. [Introduction](#introduction)
2. [What is @EmbeddedKafka?](#what-is-embedded-kafka)
3. [Setup and Configuration](#setup)
4. [Basic Producer Test](#basic-producer-test)
5. [Basic Consumer Test](#basic-consumer-test)
6. [Testing with Spring Boot](#spring-boot-testing)
7. [Testing Error Handling](#testing-error-handling)
8. [Testing DLT (Dead Letter Topic)](#testing-dlt)
9. [Testing with Multiple Partitions](#multiple-partitions)
10. [Advanced Configuration](#advanced-configuration)
11. [Common Mistakes](#common-mistakes)
12. [Best Practices](#best-practices)
13. [Interview Questions](#interview-questions)

---

## Introduction

`@EmbeddedKafka` is Spring Kafka's built-in testing annotation that starts an in-memory Kafka broker for testing. It eliminates the need for external Kafka infrastructure and provides fast, isolated test execution.

---

## What is @EmbeddedKafka?

```
@EmbeddedKafka starts an in-memory Kafka broker:

┌──────────────────────────────────────────────────────────┐
│  Test JVM Process                                        │
│                                                          │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐  │
│  │ Test Class  │───►│  Embedded   │◄───│  Your App   │  │
│  │             │    │  Kafka      │    │  (Producer/  │  │
│  │ Produce +   │    │  Broker     │    │   Consumer)  │  │
│  │ Assert      │    │             │    │             │  │
│  └─────────────┘    └─────────────┘    └─────────────┘  │
│                                                          │
│  Everything runs in the SAME JVM process.                │
│  No Docker. No external services. Fast startup (~2s).    │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

---

## Setup and Configuration

### Maven Dependency

```xml
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka-test</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.awaitility</groupId>
    <artifactId>awaitility</artifactId>
    <scope>test</scope>
</dependency>
```

### Basic Test Class

```java
@SpringBootTest
@EmbeddedKafka(
    partitions = 1,
    topics = {"order.events", "order.events.DLT"},
    brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
    }
)
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class OrderEventTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    // Tests go here...
}
```

---

## Basic Producer Test

```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"order.events"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class OrderProducerTest {

    @Autowired
    private OrderEventProducer producer;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void shouldPublishOrderCreatedEvent() throws Exception {
        // Given
        Order order = new Order("ord-123", "cust-456", BigDecimal.valueOf(99.99));

        // When
        producer.publishOrderCreated(order);

        // Then — consume and verify the message
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
            "test-group", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);

        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(
            consumerProps).createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "order.events");

        ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(
            consumer, "order.events", Duration.ofSeconds(10));

        assertThat(record.key()).isEqualTo("ord-123");
        assertThat(record.value()).contains("ord-123");
        assertThat(record.value()).contains("99.99");

        consumer.close();
    }
}
```

---

## Basic Consumer Test

```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"order.events"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class OrderConsumerTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockBean
    private PaymentService paymentService;

    @Autowired
    private OrderEventConsumer consumer; // The real consumer

    @Test
    void shouldProcessOrderCreatedEvent() throws Exception {
        // Given
        String event = """
            {
                "orderId": "ord-123",
                "customerId": "cust-456",
                "totalAmount": 99.99,
                "currency": "USD"
            }
            """;

        // When — publish to the topic
        kafkaTemplate.send("order.events", "ord-123", event).get();

        // Then — wait for consumer to process
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> {
                verify(paymentService).reservePayment(
                    eq("ord-123"),
                    eq("cust-456"),
                    eq(99.99),
                    eq("USD"));
            });
    }

    @Test
    void shouldHandleDuplicateMessages() throws Exception {
        // Given — same message sent twice
        String event = """
            {"orderId": "ord-dup", "customerId": "cust-1",
             "totalAmount": 50.00, "currency": "USD",
             "eventId": "evt-duplicate"}
            """;

        // When — send same message twice
        kafkaTemplate.send("order.events", "ord-dup", event).get();
        kafkaTemplate.send("order.events", "ord-dup", event).get();

        // Then — should process only ONCE (idempotent)
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> {
                verify(paymentService, times(1)).reservePayment(
                    eq("ord-dup"), anyString(), anyDouble(), anyString());
            });
    }
}
```

---

## Testing Error Handling

```java
@Test
void shouldRetryOnTransientError() throws Exception {
    // Given — service fails twice, then succeeds
    doThrow(new RuntimeException("Connection timeout"))
        .doThrow(new RuntimeException("Connection timeout"))
        .doNothing()
        .when(paymentService).reservePayment(
            anyString(), anyString(), anyDouble(), anyString());

    String event = """
        {"orderId": "ord-retry", "customerId": "cust-1",
         "totalAmount": 50.00, "currency": "USD"}
        """;

    // When
    kafkaTemplate.send("order.events", "ord-retry", event).get();

    // Then — called 3 times (2 retries + 1 success)
    await().atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> {
            verify(paymentService, times(3)).reservePayment(
                eq("ord-retry"), anyString(), anyDouble(), anyString());
        });
}

@Test
void shouldHandlePoisonPillMessage() throws Exception {
    // Given — an unparseable message (poison pill)
    kafkaTemplate.send("order.events", "bad-key", "NOT_VALID_JSON").get();

    // Then — a valid message AFTER the poison pill should still be processed
    String validEvent = """
        {"orderId": "ord-after-poison", "customerId": "cust-1",
         "totalAmount": 50.00, "currency": "USD"}
        """;
    kafkaTemplate.send("order.events", "ord-after-poison", validEvent).get();

    // Verify the valid message was processed
    await().atMost(Duration.ofSeconds(15))
        .untilAsserted(() -> {
            verify(paymentService).reservePayment(
                eq("ord-after-poison"), anyString(),
                anyDouble(), anyString());
        });
}
```

---

## Testing DLT (Dead Letter Topic)

```java
@SpringBootTest
@EmbeddedKafka(
    partitions = 1,
    topics = {"order.events", "order.events.DLT"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class DLTTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @MockBean
    private PaymentService paymentService;

    @Test
    void shouldSendFailedMessageToDLT() throws Exception {
        // Given — service always fails
        doThrow(new RuntimeException("Permanent failure"))
            .when(paymentService).reservePayment(
                anyString(), anyString(), anyDouble(), anyString());

        String event = """
            {"orderId": "ord-dlt", "customerId": "cust-1",
             "totalAmount": 50.00, "currency": "USD"}
            """;

        // When
        kafkaTemplate.send("order.events", "ord-dlt", event).get();

        // Then — message should appear in DLT after retries exhausted
        Consumer<String, String> dltConsumer = createConsumer("dlt-test-group");
        embeddedKafka.consumeFromAnEmbeddedTopic(dltConsumer, "order.events.DLT");

        ConsumerRecord<String, String> dltRecord =
            KafkaTestUtils.getSingleRecord(
                dltConsumer, "order.events.DLT", Duration.ofSeconds(30));

        assertThat(dltRecord.key()).isEqualTo("ord-dlt");
        assertThat(dltRecord.value()).contains("ord-dlt");

        // Verify DLT headers contain error info
        Header exceptionHeader = dltRecord.headers()
            .lastHeader("kafka_dlt-exception-message");
        assertThat(new String(exceptionHeader.value()))
            .contains("Permanent failure");

        dltConsumer.close();
    }

    private Consumer<String, String> createConsumer(String groupId) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
            groupId, "true", embeddedKafka);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<String, String>(props)
            .createConsumer();
    }
}
```

---

## Testing with Multiple Partitions

```java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"order.events"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class PartitioningTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void shouldMaintainOrderingPerKey() throws Exception {
        // Given — multiple events for the same order
        String orderId = "ord-ordering-test";

        List<String> events = List.of(
            "{\"type\":\"OrderCreated\",\"orderId\":\"" + orderId + "\"}",
            "{\"type\":\"PaymentReceived\",\"orderId\":\"" + orderId + "\"}",
            "{\"type\":\"OrderShipped\",\"orderId\":\"" + orderId + "\"}"
        );

        // When — send all with same key (same partition)
        for (String event : events) {
            kafkaTemplate.send("order.events", orderId, event).get();
        }

        // Then — all should be in the same partition, in order
        Consumer<String, String> consumer = createConsumer("ordering-test");
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "order.events");

        ConsumerRecords<String, String> records =
            KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));

        List<ConsumerRecord<String, String>> orderRecords = new ArrayList<>();
        records.forEach(record -> {
            if (record.key().equals(orderId)) {
                orderRecords.add(record);
            }
        });

        // Verify ordering
        assertThat(orderRecords).hasSize(3);
        assertThat(orderRecords.get(0).value()).contains("OrderCreated");
        assertThat(orderRecords.get(1).value()).contains("PaymentReceived");
        assertThat(orderRecords.get(2).value()).contains("OrderShipped");

        // Verify same partition
        int partition = orderRecords.get(0).partition();
        assertThat(orderRecords).allMatch(r -> r.partition() == partition);

        consumer.close();
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Not setting `auto-offset-reset=earliest` | Consumer misses test messages | Always set in test properties |
| Using `Thread.sleep` instead of Awaitility | Slow, flaky tests | Use `await().atMost()` |
| Not closing test consumers | Resource leaks | Close in `@AfterEach` or try-finally |
| Hardcoded ports in tests | Port conflicts in CI | Use `${spring.embedded.kafka.brokers}` |
| Shared state between tests | Test interference | Unique group IDs, independent assertions |
| Not testing error paths | Missed failure scenarios | Test poison pills, retries, DLT |

---

## Best Practices

1. **Use `${spring.embedded.kafka.brokers}`** — don't hardcode broker addresses.
2. **Set `auto-offset-reset=earliest`** in test properties.
3. **Use Awaitility** for all async assertions.
4. **Unique consumer groups per test** to avoid offset conflicts.
5. **Close test consumers** in cleanup methods.
6. **Test error handling** — poison pills, retries, DLT.
7. **Keep Embedded Kafka tests focused** — test one behavior per test.
8. **Use `@DirtiesContext`** sparingly — it restarts the entire context.

---

## Interview Questions

### Q1: When would you choose @EmbeddedKafka over Testcontainers?

**Answer**: Choose `@EmbeddedKafka` for fast component tests that validate Kafka listener behavior, serialization, and basic producer/consumer flows. It starts in ~2 seconds, runs in-process, and doesn't require Docker. Choose Testcontainers when you need realistic behavior: Schema Registry, multi-broker clusters, authentication, or behavior that differs between embedded and real Kafka.

### Q2: How do you handle test ordering issues with Embedded Kafka?

**Answer**: Messages in Embedded Kafka follow the same ordering rules as real Kafka: ordering is guaranteed within a partition, not across partitions. For tests requiring ordering: (1) Use a single partition (`partitions = 1`). (2) Use the same message key (routes to same partition). (3) Assert ordering only within the same key. (4) Use unique consumer groups per test to avoid reading other tests' messages.

### Q3: How do you test that a consumer correctly sends failed messages to a Dead Letter Topic?

**Answer**: (1) Configure `@EmbeddedKafka` with both the main topic and DLT topic. (2) Mock the downstream service to always throw an exception. (3) Produce a message to the main topic. (4) Create a test consumer for the DLT topic. (5) Assert that the message appears in the DLT with correct headers (exception message, original topic). (6) Verify the retry count matches your configuration.

---

*Next: [03-testcontainers-kafka.md](./03-testcontainers-kafka.md) - Testcontainers for Kafka*

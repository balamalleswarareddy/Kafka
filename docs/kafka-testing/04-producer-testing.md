# Testing Kafka Producers

## Table of Contents
1. [Introduction](#introduction)
2. [Unit Testing Producers](#unit-testing)
3. [Using MockProducer](#mockproducer)
4. [Testing KafkaTemplate](#testing-kafkatemplate)
5. [Testing Serialization](#testing-serialization)
6. [Testing Error Callbacks](#testing-errors)
7. [Testing Transactions](#testing-transactions)
8. [Testing with Spring Boot](#spring-boot-tests)
9. [Common Mistakes](#common-mistakes)
10. [Best Practices](#best-practices)
11. [Interview Questions](#interview-questions)

---

## Introduction

Kafka producer testing ensures that your application sends correct messages to the right topics with proper keys, headers, and serialization. This chapter covers unit testing (no Kafka needed), component testing (Embedded Kafka), and verification patterns.

---

## Unit Testing Producers

### The Producer Under Test

```java
@Service
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public CompletableFuture<SendResult<String, String>>
            publishOrderCreated(Order order) {

        OrderCreatedEvent event = new OrderCreatedEvent(
            UUID.randomUUID().toString(),
            order.getId(),
            order.getCustomerId(),
            order.getTotalAmount(),
            Instant.now()
        );

        String payload = objectMapper.writeValueAsString(event);

        ProducerRecord<String, String> record = new ProducerRecord<>(
            "order.events",
            null,           // partition
            order.getId(),  // key
            payload         // value
        );

        record.headers()
            .add("eventType", "OrderCreated".getBytes())
            .add("source", "order-service".getBytes());

        return kafkaTemplate.send(record);
    }
}
```

### Unit Test with Mocked KafkaTemplate

```java
@ExtendWith(MockitoExtension.class)
class OrderEventProducerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private OrderEventProducer producer;

    @Captor
    private ArgumentCaptor<ProducerRecord<String, String>> recordCaptor;

    @Test
    void shouldPublishOrderCreatedEventWithCorrectTopic() throws Exception {
        // Given
        when(kafkaTemplate.send(any(ProducerRecord.class)))
            .thenReturn(CompletableFuture.completedFuture(mockSendResult()));

        Order order = new Order("ord-123", "cust-456",
            BigDecimal.valueOf(99.99));

        // When
        producer.publishOrderCreated(order);

        // Then
        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<String, String> captured = recordCaptor.getValue();

        assertThat(captured.topic()).isEqualTo("order.events");
        assertThat(captured.key()).isEqualTo("ord-123");
    }

    @Test
    void shouldSetCorrectMessageKey() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
            .thenReturn(CompletableFuture.completedFuture(mockSendResult()));

        Order order = new Order("ord-789", "cust-012",
            BigDecimal.valueOf(50.00));

        producer.publishOrderCreated(order);

        verify(kafkaTemplate).send(recordCaptor.capture());
        assertThat(recordCaptor.getValue().key()).isEqualTo("ord-789");
    }

    @Test
    void shouldIncludeCorrectHeaders() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
            .thenReturn(CompletableFuture.completedFuture(mockSendResult()));

        Order order = new Order("ord-123", "cust-456",
            BigDecimal.valueOf(99.99));

        producer.publishOrderCreated(order);

        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<String, String> record = recordCaptor.getValue();

        assertThat(new String(record.headers()
            .lastHeader("eventType").value()))
            .isEqualTo("OrderCreated");
        assertThat(new String(record.headers()
            .lastHeader("source").value()))
            .isEqualTo("order-service");
    }

    @Test
    void shouldSerializePayloadCorrectly() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
            .thenReturn(CompletableFuture.completedFuture(mockSendResult()));

        Order order = new Order("ord-123", "cust-456",
            BigDecimal.valueOf(99.99));

        producer.publishOrderCreated(order);

        verify(kafkaTemplate).send(recordCaptor.capture());
        String payload = recordCaptor.getValue().value();

        JsonNode json = objectMapper.readTree(payload);
        assertThat(json.get("orderId").asText()).isEqualTo("ord-123");
        assertThat(json.get("customerId").asText()).isEqualTo("cust-456");
        assertThat(json.get("totalAmount").asDouble()).isEqualTo(99.99);
        assertThat(json.has("eventId")).isTrue();
        assertThat(json.has("timestamp")).isTrue();
    }

    @Test
    void shouldHandleSendFailure() {
        CompletableFuture<SendResult<String, String>> future =
            new CompletableFuture<>();
        future.completeExceptionally(
            new RuntimeException("Broker unavailable"));

        when(kafkaTemplate.send(any(ProducerRecord.class)))
            .thenReturn(future);

        Order order = new Order("ord-123", "cust-456",
            BigDecimal.valueOf(99.99));

        CompletableFuture<?> result = producer.publishOrderCreated(order);

        assertThat(result).isCompletedExceptionally();
    }

    private SendResult<String, String> mockSendResult() {
        RecordMetadata metadata = new RecordMetadata(
            new TopicPartition("order.events", 0),
            0, 0, System.currentTimeMillis(), 0, 0);
        return new SendResult<>(
            new ProducerRecord<>("order.events", "key", "value"),
            metadata);
    }
}
```

---

## Using MockProducer

```java
class MockProducerTest {

    private MockProducer<String, String> mockProducer;

    @BeforeEach
    void setUp() {
        mockProducer = new MockProducer<>(
            true, // auto-complete
            new StringSerializer(),
            new StringSerializer());
    }

    @Test
    void shouldSendMessageToCorrectTopic() {
        // When
        ProducerRecord<String, String> record = new ProducerRecord<>(
            "order.events", "ord-123", "{\"orderId\":\"ord-123\"}");
        mockProducer.send(record);

        // Then
        List<ProducerRecord<String, String>> history =
            mockProducer.history();
        assertThat(history).hasSize(1);
        assertThat(history.get(0).topic()).isEqualTo("order.events");
        assertThat(history.get(0).key()).isEqualTo("ord-123");
    }

    @Test
    void shouldTrackMultipleSends() {
        mockProducer.send(new ProducerRecord<>("topic-a", "key1", "val1"));
        mockProducer.send(new ProducerRecord<>("topic-b", "key2", "val2"));
        mockProducer.send(new ProducerRecord<>("topic-a", "key3", "val3"));

        assertThat(mockProducer.history()).hasSize(3);
        assertThat(mockProducer.history().stream()
            .filter(r -> r.topic().equals("topic-a"))
            .count()).isEqualTo(2);
    }

    @Test
    void shouldSimulateSendFailure() {
        // Manual completion mode
        MockProducer<String, String> manualProducer = new MockProducer<>(
            false, new StringSerializer(), new StringSerializer());

        Future<RecordMetadata> future = manualProducer.send(
            new ProducerRecord<>("topic", "key", "value"));

        // Simulate failure
        RuntimeException exception = new RuntimeException("Broker down");
        manualProducer.errorNext(exception);

        assertThatThrownBy(future::get)
            .hasCauseInstanceOf(RuntimeException.class)
            .hasMessageContaining("Broker down");
    }

    @AfterEach
    void tearDown() {
        mockProducer.close();
    }
}
```

---

## Testing Serialization

```java
class SerializationTest {

    private final ObjectMapper objectMapper = new ObjectMapper()
        .registerModule(new JavaTimeModule());

    @Test
    void shouldSerializeOrderCreatedEvent() throws Exception {
        OrderCreatedEvent event = new OrderCreatedEvent(
            "evt-123", "ord-456", "cust-789",
            BigDecimal.valueOf(99.99), Instant.parse("2025-03-15T10:30:00Z"));

        String json = objectMapper.writeValueAsString(event);

        assertThat(json).contains("\"orderId\":\"ord-456\"");
        assertThat(json).contains("\"totalAmount\":99.99");
    }

    @Test
    void shouldDeserializeOrderCreatedEvent() throws Exception {
        String json = """
            {
                "eventId": "evt-123",
                "orderId": "ord-456",
                "customerId": "cust-789",
                "totalAmount": 99.99,
                "timestamp": "2025-03-15T10:30:00Z"
            }
            """;

        OrderCreatedEvent event = objectMapper.readValue(
            json, OrderCreatedEvent.class);

        assertThat(event.orderId()).isEqualTo("ord-456");
        assertThat(event.totalAmount())
            .isEqualByComparingTo(BigDecimal.valueOf(99.99));
    }

    @Test
    void shouldHandleNullableFields() throws Exception {
        String json = """
            {
                "eventId": "evt-123",
                "orderId": "ord-456",
                "customerId": "cust-789",
                "totalAmount": 99.99,
                "timestamp": "2025-03-15T10:30:00Z",
                "discountCode": null
            }
            """;

        OrderCreatedEvent event = objectMapper.readValue(
            json, OrderCreatedEvent.class);

        assertThat(event.discountCode()).isNull();
    }

    @Test
    void shouldBeBackwardCompatible_missingNewField() throws Exception {
        // Simulate old V1 event (no currency field)
        String v1Json = """
            {
                "eventId": "evt-123",
                "orderId": "ord-456",
                "customerId": "cust-789",
                "totalAmount": 99.99,
                "timestamp": "2025-03-15T10:30:00Z"
            }
            """;

        // V2 class has currency field with default
        OrderCreatedEventV2 event = objectMapper.readValue(
            v1Json, OrderCreatedEventV2.class);

        // New field should use default value
        assertThat(event.currency()).isEqualTo("USD");
    }
}
```

---

## Testing with Spring Boot

```java
@SpringBootTest
@EmbeddedKafka(
    partitions = 1,
    topics = {"order.events"})
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class OrderEventProducerIntegrationTest {

    @Autowired
    private OrderEventProducer producer;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    private Consumer<String, String> testConsumer;

    @BeforeEach
    void setUp() {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
            "producer-test-group-" + UUID.randomUUID(),
            "true", embeddedKafka);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);

        testConsumer = new DefaultKafkaConsumerFactory<String, String>(props)
            .createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(testConsumer, "order.events");
    }

    @AfterEach
    void tearDown() {
        testConsumer.close();
    }

    @Test
    void shouldPublishToRealKafka() throws Exception {
        Order order = new Order("ord-integration-1", "cust-1",
            BigDecimal.valueOf(150.00));

        producer.publishOrderCreated(order);

        ConsumerRecord<String, String> record =
            KafkaTestUtils.getSingleRecord(
                testConsumer, "order.events", Duration.ofSeconds(10));

        assertThat(record.key()).isEqualTo("ord-integration-1");
        assertThat(record.value()).contains("150.0");
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Not verifying message key | Wrong partitioning in prod | Assert key in every producer test |
| Not testing headers | Missing metadata in consumers | Capture and assert headers |
| Only testing happy path | Unhandled send failures | Test error callbacks |
| Not testing serialization | Runtime deserialization errors | Dedicated serialization tests |
| Using real Kafka for unit tests | Slow tests | Mock KafkaTemplate for unit tests |

---

## Best Practices

1. **Unit test with mocks** — verify topic, key, headers, payload without Kafka.
2. **Test serialization separately** — ensure JSON/Avro roundtrips work.
3. **Capture ProducerRecords** — use `ArgumentCaptor` to inspect sent records.
4. **Test error handling** — simulate broker failures with `CompletableFuture`.
5. **Integration test with Embedded Kafka** — verify end-to-end send + receive.
6. **Test backward compatibility** — ensure old events can still be deserialized.
7. **Verify message key strategy** — keys drive partitioning and ordering.

---

## Interview Questions

### Q1: How do you unit test a Kafka producer without a running Kafka cluster?

**Answer**: Mock the `KafkaTemplate` using Mockito. Use `ArgumentCaptor` to capture the `ProducerRecord` and assert its topic, key, value, and headers. For lower-level tests, use Kafka's `MockProducer` class which tracks sent records in memory. Both approaches verify the producer's behavior without any infrastructure dependency.

### Q2: What aspects of a Kafka producer should be tested?

**Answer**: (1) Correct topic. (2) Message key (for partitioning). (3) Serialized payload content. (4) Headers (event type, correlation ID). (5) Error handling on send failure. (6) Retry behavior. (7) Transactional behavior if using transactions. (8) Metrics/logging. The most critical are topic, key, and payload — they directly affect message routing and consumer processing.

### Q3: How do you test that a producer correctly handles broker unavailability?

**Answer**: At the unit level, mock `KafkaTemplate.send()` to return a `CompletableFuture` that completes exceptionally. Assert that the error callback is invoked and appropriate action is taken (retry, log, alert). At the integration level, use Testcontainers to start and stop the Kafka container during the test to simulate real broker failure.

---

*Next: [05-consumer-testing.md](./05-consumer-testing.md) - Testing Kafka Consumers*

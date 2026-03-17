# Schema Registry with Spring Boot

## Table of Contents
1. [Introduction](#introduction)
2. [Project Setup](#project-setup)
3. [Producer Configuration](#producer-configuration)
4. [Consumer Configuration](#consumer-configuration)
5. [Avro Schema Definition](#avro-schema-definition)
6. [Code Generation Setup](#code-generation-setup)
7. [Complete Producer Example](#complete-producer-example)
8. [Complete Consumer Example](#complete-consumer-example)
9. [Error Handling](#error-handling)
10. [Testing with Embedded Schema Registry](#testing)
11. [Confluent Cloud Configuration](#confluent-cloud)
12. [Multi-Schema Topics](#multi-schema-topics)
13. [Common Mistakes](#common-mistakes)
14. [Best Practices](#best-practices)
15. [Interview Questions](#interview-questions)

---

## Introduction

This guide covers the complete integration of Confluent Schema Registry with Spring Boot applications, from project setup to production configuration. We'll use Avro serialization with SpecificRecord code generation.

---

## Project Setup

### Maven Dependencies

```xml
<properties>
    <avro.version>1.11.3</avro.version>
    <confluent.version>7.6.0</confluent.version>
</properties>

<repositories>
    <repository>
        <id>confluent</id>
        <url>https://packages.confluent.io/maven/</url>
    </repository>
</repositories>

<dependencies>
    <!-- Spring Kafka -->
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>

    <!-- Avro -->
    <dependency>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro</artifactId>
        <version>${avro.version}</version>
    </dependency>

    <!-- Confluent Avro Serializer/Deserializer -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
        <version>${confluent.version}</version>
    </dependency>

    <!-- Schema Registry Client -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-schema-registry-client</artifactId>
        <version>${confluent.version}</version>
    </dependency>

    <!-- Test -->
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka-test</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>
```

### Avro Code Generation Plugin

```xml
<build>
    <plugins>
        <plugin>
            <groupId>org.apache.avro</groupId>
            <artifactId>avro-maven-plugin</artifactId>
            <version>${avro.version}</version>
            <executions>
                <execution>
                    <phase>generate-sources</phase>
                    <goals>
                        <goal>schema</goal>
                    </goals>
                    <configuration>
                        <sourceDirectory>
                            ${project.basedir}/src/main/avro
                        </sourceDirectory>
                        <outputDirectory>
                            ${project.build.directory}/generated-sources/avro
                        </outputDirectory>
                        <stringType>String</stringType>
                        <fieldVisibility>PRIVATE</fieldVisibility>
                        <enableDecimalLogicalType>true</enableDecimalLogicalType>
                    </configuration>
                </execution>
            </executions>
        </plugin>
    </plugins>
</build>
```

---

## Producer Configuration

### Application Properties

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    producer:
      acks: all
      retries: 3
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      properties:
        schema.registry.url: ${SCHEMA_REGISTRY_URL:http://localhost:8081}
        auto.register.schemas: ${AUTO_REGISTER:false}
        use.latest.version: true
        # For Confluent Cloud
        # basic.auth.credentials.source: USER_INFO
        # basic.auth.user.info: ${SR_KEY}:${SR_SECRET}
```

### Java Configuration (Alternative)

```java
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.producer.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public ProducerFactory<String, SpecificRecord> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            KafkaAvroSerializer.class);
        config.put("schema.registry.url", schemaRegistryUrl);
        config.put("auto.register.schemas", false);
        config.put("use.latest.version", true);

        // Performance tuning
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);

        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, SpecificRecord> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

---

## Consumer Configuration

### Application Properties

```yaml
spring:
  kafka:
    consumer:
      group-id: ${spring.application.name}
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer
      properties:
        schema.registry.url: ${SCHEMA_REGISTRY_URL:http://localhost:8081}
        specific.avro.reader: true
```

### Java Configuration with Error Handling

```java
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public ConsumerFactory<String, SpecificRecord> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);
        // Wrap Avro deserializer in error handling deserializer
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
            KafkaAvroDeserializer.class);
        config.put("schema.registry.url", schemaRegistryUrl);
        config.put("specific.avro.reader", true);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, SpecificRecord>
            kafkaListenerContainerFactory() {

        ConcurrentKafkaListenerContainerFactory<String, SpecificRecord>
            factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setCommonErrorHandler(errorHandler());
        return factory;
    }

    @Bean
    public DefaultErrorHandler errorHandler() {
        // Retry 3 times, then send to DLT
        return new DefaultErrorHandler(
            new DeadLetterPublishingRecoverer(kafkaTemplate()),
            new FixedBackOff(1000L, 3L));
    }
}
```

---

## Avro Schema Definition

### File Structure

```
src/
├── main/
│   ├── avro/
│   │   ├── order-created-event.avsc
│   │   ├── order-updated-event.avsc
│   │   ├── order-item.avsc
│   │   └── order-status.avsc
│   ├── java/
│   │   └── com/example/...
│   └── resources/
│       └── application.yml
```

### Example Schemas

```json
// src/main/avro/order-status.avsc
{
  "type": "enum",
  "name": "OrderStatus",
  "namespace": "com.example.events",
  "symbols": ["PENDING", "CONFIRMED", "PROCESSING",
              "SHIPPED", "DELIVERED", "CANCELLED"]
}

// src/main/avro/order-item.avsc
{
  "type": "record",
  "name": "OrderItem",
  "namespace": "com.example.events",
  "fields": [
    {"name": "productId", "type": "string"},
    {"name": "productName", "type": "string"},
    {"name": "quantity", "type": "int"},
    {"name": "unitPrice", "type": "double"}
  ]
}

// src/main/avro/order-created-event.avsc
{
  "type": "record",
  "name": "OrderCreatedEvent",
  "namespace": "com.example.events",
  "doc": "Published when a customer places a new order",
  "fields": [
    {"name": "eventId", "type": "string"},
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "totalAmount", "type": "double"},
    {"name": "currency", "type": "string", "default": "USD"},
    {
      "name": "items",
      "type": {"type": "array", "items": "com.example.events.OrderItem"}
    },
    {"name": "status", "type": "com.example.events.OrderStatus"},
    {
      "name": "metadata",
      "type": ["null", {"type": "map", "values": "string"}],
      "default": null
    },
    {
      "name": "createdAt",
      "type": {"type": "long", "logicalType": "timestamp-millis"}
    }
  ]
}
```

---

## Complete Producer Example

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventProducer {

    private final KafkaTemplate<String, SpecificRecord> kafkaTemplate;
    private static final String TOPIC = "order.events";

    public CompletableFuture<SendResult<String, SpecificRecord>>
            publishOrderCreated(Order order) {

        OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setOrderId(order.getId())
            .setCustomerId(order.getCustomerId())
            .setTotalAmount(order.getTotalAmount().doubleValue())
            .setCurrency(order.getCurrency())
            .setItems(order.getItems().stream()
                .map(item -> OrderItem.newBuilder()
                    .setProductId(item.getProductId())
                    .setProductName(item.getName())
                    .setQuantity(item.getQuantity())
                    .setUnitPrice(item.getPrice().doubleValue())
                    .build())
                .toList())
            .setStatus(OrderStatus.PENDING)
            .setMetadata(Map.of(
                "source", "order-service",
                "correlationId", MDC.get("correlationId")))
            .setCreatedAt(Instant.now().toEpochMilli())
            .build();

        return kafkaTemplate.send(TOPIC, order.getId(), event)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Failed to publish OrderCreated for order {}",
                        order.getId(), ex);
                } else {
                    log.info("Published OrderCreated: {} to partition {} offset {}",
                        order.getId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                }
            });
    }
}
```

---

## Complete Consumer Example

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final PaymentService paymentService;
    private final IdempotencyChecker idempotencyChecker;

    @KafkaListener(
        topics = "order.events",
        groupId = "payment-service",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderEvent(
            ConsumerRecord<String, SpecificRecord> record,
            Acknowledgment acknowledgment) {

        SpecificRecord value = record.value();

        if (value instanceof OrderCreatedEvent event) {
            handleOrderCreated(event);
        } else if (value instanceof OrderCancelledEvent event) {
            handleOrderCancelled(event);
        } else {
            log.debug("Ignoring event type: {}",
                value.getClass().getSimpleName());
        }

        acknowledgment.acknowledge();
    }

    private void handleOrderCreated(OrderCreatedEvent event) {
        // Idempotency check
        if (idempotencyChecker.isProcessed(event.getEventId())) {
            log.info("Event {} already processed, skipping",
                event.getEventId());
            return;
        }

        log.info("Processing OrderCreated: order={}, customer={}, amount={}",
            event.getOrderId(),
            event.getCustomerId(),
            event.getTotalAmount());

        // Type-safe access to nested objects
        for (OrderItem item : event.getItems()) {
            log.debug("  Item: {} x{} @ {}",
                item.getProductName(),
                item.getQuantity(),
                item.getUnitPrice());
        }

        // Access metadata
        if (event.getMetadata() != null) {
            String correlationId = event.getMetadata().get("correlationId");
            MDC.put("correlationId", correlationId);
        }

        paymentService.reservePayment(
            event.getOrderId(),
            event.getCustomerId(),
            event.getTotalAmount(),
            event.getCurrency());

        idempotencyChecker.markProcessed(event.getEventId());
    }
}
```

---

## Testing with Embedded Schema Registry

```java
@SpringBootTest
@EmbeddedKafka(
    partitions = 1,
    topics = {"order.events"},
    brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
    })
class OrderEventIntegrationTest {

    @Autowired
    private KafkaTemplate<String, SpecificRecord> kafkaTemplate;

    @Autowired
    private OrderEventConsumer consumer;

    // Use MockSchemaRegistryClient for testing
    @TestConfiguration
    static class TestConfig {
        @Bean
        public SchemaRegistryClient schemaRegistryClient() {
            return new MockSchemaRegistryClient();
        }
    }

    @Test
    void shouldProcessOrderCreatedEvent() throws Exception {
        // Given
        OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
            .setEventId("test-event-1")
            .setOrderId("test-order-1")
            .setCustomerId("test-customer-1")
            .setTotalAmount(99.99)
            .setCurrency("USD")
            .setItems(List.of(
                OrderItem.newBuilder()
                    .setProductId("prod-1")
                    .setProductName("Test Product")
                    .setQuantity(1)
                    .setUnitPrice(99.99)
                    .build()))
            .setStatus(OrderStatus.PENDING)
            .setCreatedAt(Instant.now().toEpochMilli())
            .build();

        // When
        kafkaTemplate.send("order.events", "test-order-1", event).get();

        // Then
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> {
                verify(paymentService).reservePayment(
                    "test-order-1", "test-customer-1", 99.99, "USD");
            });
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| `specific.avro.reader: false` | Get GenericRecord instead of SpecificRecord | Set to `true` |
| Missing Confluent Maven repo | Can't resolve dependencies | Add Confluent repository |
| Not wrapping with ErrorHandlingDeserializer | Consumer crash on bad data | Wrap Avro deserializer |
| Schema auto-register in production | Unreviewed changes | Disable in prod, register via CI/CD |
| Not running code generation | Classes not found | Run `mvn generate-sources` |
| Wrong namespace in schema | Class not found | Match namespace to Java package |

---

## Best Practices

1. **Store `.avsc` files in a shared schema repository** — ensures consistency across services.
2. **Use SpecificRecord** for domain services (type safety).
3. **Wrap Avro deserializer** with `ErrorHandlingDeserializer`.
4. **Disable auto-registration** in production.
5. **Run code generation in CI** — `mvn generate-sources` before compile.
6. **Test with MockSchemaRegistryClient** — no external dependency needed.
7. **Use `@KafkaListener`** with manual `Acknowledgment` for reliable processing.
8. **Include eventId** in every event for idempotency.

---

## Interview Questions

### Q1: How do you handle deserialization errors when using Avro with Spring Kafka?

**Answer**: Wrap `KafkaAvroDeserializer` with `ErrorHandlingDeserializer`. The wrapper catches all deserialization exceptions and makes them available to the error handler instead of crashing the consumer. Configure a `DefaultErrorHandler` with `DeadLetterPublishingRecoverer` to send failed records to a DLT. This ensures one bad message doesn't block the entire consumer group.

### Q2: How does the Avro serializer know which Schema Registry to use?

**Answer**: The `schema.registry.url` property is passed to the `KafkaAvroSerializer`/`KafkaAvroDeserializer`. The serializer registers/looks up schemas using this URL. In Spring Boot, configure it via `spring.kafka.producer.properties.schema.registry.url`. The serializer/deserializer caches schemas locally, so Schema Registry is only called once per new schema version.

### Q3: Can you mix SpecificRecord and GenericRecord consumers on the same topic?

**Answer**: Yes. Each consumer group independently configures `specific.avro.reader`. One consumer group can use `true` (SpecificRecord) while another uses `false` (GenericRecord). This is useful when a domain service needs type safety (SpecificRecord) but a generic logging or analytics service needs flexibility (GenericRecord).

---

*Next: [06-event-contract-design.md](./06-event-contract-design.md) - Designing Event Contracts*

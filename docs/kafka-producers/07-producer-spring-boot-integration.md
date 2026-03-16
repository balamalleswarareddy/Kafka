# Kafka Producer Spring Boot Integration - Complete Guide

## Table of Contents
1. [Introduction](#introduction)
2. [Spring Kafka Setup](#spring-kafka-setup)
3. [KafkaTemplate Deep Dive](#kafkatemplate-deep-dive)
4. [Producer Configuration](#producer-configuration)
5. [Serialization Strategies](#serialization-strategies)
6. [Transactional Producers](#transactional-producers)
7. [Topic Auto-Creation](#topic-auto-creation)
8. [Testing Producers](#testing-producers)
9. [Production Best Practices](#production-best-practices)
10. [Common Mistakes](#common-mistakes)
11. [Interview Questions](#interview-questions)

---

## Introduction

Spring Kafka provides a high-level abstraction over the Apache Kafka client, making it easy to build production-ready Kafka producers in Spring Boot applications. This document covers everything from basic setup to advanced patterns.

---

## Spring Kafka Setup

### Dependencies

```xml
<!-- pom.xml -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
<!-- Spring Boot auto-configures Kafka based on application properties -->
```

```groovy
// build.gradle
implementation 'org.springframework.kafka:spring-kafka'
```

### Minimal Configuration

```yaml
# application.yml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

---

## KafkaTemplate Deep Dive

### Core API

```java
@Service
public class KafkaTemplateExamples {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    // 1. Send to topic (partition determined by key)
    public void sendBasic(String topic, String key, Object value) {
        kafkaTemplate.send(topic, key, value);
    }

    // 2. Send to specific partition
    public void sendToPartition(String topic, int partition, 
                                 String key, Object value) {
        kafkaTemplate.send(topic, partition, key, value);
    }

    // 3. Send with timestamp
    public void sendWithTimestamp(String topic, String key, Object value) {
        kafkaTemplate.send(topic, null, System.currentTimeMillis(), key, value);
    }

    // 4. Send ProducerRecord (full control)
    public void sendRecord(String topic, String key, Object value,
                           Map<String, String> headers) {
        ProducerRecord<String, Object> record = 
            new ProducerRecord<>(topic, key, value);
        
        headers.forEach((k, v) -> 
            record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
        
        kafkaTemplate.send(record);
    }

    // 5. Send with callback
    public void sendWithCallback(String topic, String key, Object value) {
        kafkaTemplate.send(topic, key, value)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    RecordMetadata metadata = result.getRecordMetadata();
                    log.info("Sent to partition={} offset={}", 
                        metadata.partition(), metadata.offset());
                } else {
                    log.error("Send failed", ex);
                }
            });
    }

    // 6. Synchronous send (blocking)
    public RecordMetadata sendSync(String topic, String key, Object value) 
            throws Exception {
        SendResult<String, Object> result = 
            kafkaTemplate.send(topic, key, value).get(10, TimeUnit.SECONDS);
        return result.getRecordMetadata();
    }

    // 7. Send to default topic
    public void sendToDefault(Object value) {
        kafkaTemplate.setDefaultTopic("default-events");
        kafkaTemplate.sendDefault("key", value);
    }
}
```

### Routing Template

```java
@Configuration
public class MultiTemplateConfig {

    // Template for JSON events
    @Bean
    public KafkaTemplate<String, Object> jsonKafkaTemplate(
            ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    // Template for String messages
    @Bean("stringKafkaTemplate")
    public KafkaTemplate<String, String> stringKafkaTemplate() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
    }

    // Template for Avro messages
    @Bean("avroKafkaTemplate")
    public KafkaTemplate<String, GenericRecord> avroKafkaTemplate() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, 
            KafkaAvroSerializer.class);
        config.put("schema.registry.url", "http://localhost:8081");
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
    }
}
```

---

## Producer Configuration

### Complete Production Configuration

```java
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        
        // Connection
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "order-service-producer");
        
        // Serialization
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // Durability
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        
        // Performance
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // Type mapping for consumers
        config.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);
        
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory());
        template.setObservationEnabled(true);  // Enable tracing
        return template;
    }
}
```

---

## Serialization Strategies

### JSON Serialization

```java
// Automatic type information in headers
@Bean
public ProducerFactory<String, Object> jsonProducerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
    config.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);
    // Header: __TypeId__ = com.example.Order
    return new DefaultKafkaProducerFactory<>(config);
}

// Usage - Spring auto-serializes to JSON
kafkaTemplate.send("orders", order.getId(), order);
```

### Custom Serializer

```java
public class OrderSerializer implements Serializer<Order> {
    
    private final ObjectMapper mapper = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Override
    public byte[] serialize(String topic, Order order) {
        try {
            return mapper.writeValueAsBytes(order);
        } catch (JsonProcessingException e) {
            throw new SerializationException("Error serializing Order", e);
        }
    }
}
```

---

## Transactional Producers

### Configuration

```java
@Configuration
public class TransactionalProducerConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        
        DefaultKafkaProducerFactory<String, Object> factory =
            new DefaultKafkaProducerFactory<>(config);
        factory.setTransactionIdPrefix("tx-order-service-");
        return factory;
    }

    @Bean
    public KafkaTransactionManager<String, Object> kafkaTransactionManager(
            ProducerFactory<String, Object> pf) {
        return new KafkaTransactionManager<>(pf);
    }
}

@Service
public class TransactionalOrderService {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    // Option 1: Declarative transactions
    @Transactional("kafkaTransactionManager")
    public void processOrder(Order order) {
        kafkaTemplate.send("orders", order.getId(), order);
        kafkaTemplate.send("notifications", order.getCustomerId(), 
            new OrderNotification(order));
        // Both sends are part of the same transaction
        // If either fails, both are rolled back
    }

    // Option 2: Programmatic transactions
    public void processOrderProgrammatic(Order order) {
        kafkaTemplate.executeInTransaction(ops -> {
            ops.send("orders", order.getId(), order);
            ops.send("audit", "ORDER_CREATED", order);
            return true;
        });
    }
}
```

---

## Topic Auto-Creation

```java
@Configuration
public class TopicConfig {

    @Bean
    public KafkaAdmin kafkaAdmin(
            @Value("${spring.kafka.bootstrap-servers}") String servers) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
        return new KafkaAdmin(configs);
    }

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name("orders")
                .partitions(6)
                .replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, "delete")
                .build();
    }

    @Bean
    public NewTopic ordersDLQ() {
        return TopicBuilder.name("orders.DLQ")
                .partitions(3)
                .replicas(3)
                .config(TopicConfig.RETENTION_MS_CONFIG, "2592000000") // 30 days
                .build();
    }

    @Bean
    public NewTopic compactedTopic() {
        return TopicBuilder.name("user-profiles")
                .partitions(6)
                .replicas(3)
                .compact()  // Log compaction
                .build();
    }
}
```

---

## Testing Producers

### Unit Testing with MockProducer

```java
@ExtendWith(MockitoExtension.class)
class OrderProducerTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @InjectMocks
    private OrderProducer orderProducer;

    @Test
    void shouldSendOrderEvent() {
        Order order = new Order("ORD-123", "CREATED");
        
        when(kafkaTemplate.send(anyString(), anyString(), any()))
            .thenReturn(CompletableFuture.completedFuture(
                new SendResult<>(null, new RecordMetadata(
                    new TopicPartition("orders", 0), 0, 0, 0, 0, 0))));

        orderProducer.sendOrder(order);

        verify(kafkaTemplate).send("orders", "ORD-123", order);
    }
}
```

### Integration Testing with EmbeddedKafka

```java
@SpringBootTest
@EmbeddedKafka(
    partitions = 3,
    topics = {"orders", "orders.DLQ"},
    brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
    }
)
class OrderProducerIntegrationTest {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void shouldSendAndReceiveOrder() throws Exception {
        Order order = new Order("ORD-123", "CREATED");
        
        kafkaTemplate.send("orders", order.getId(), order).get(10, TimeUnit.SECONDS);

        // Verify with consumer
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
            "test-group", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        try (Consumer<String, Object> consumer = 
                new DefaultKafkaConsumerFactory<>(consumerProps).createConsumer()) {
            consumer.subscribe(List.of("orders"));
            ConsumerRecords<String, Object> records = 
                KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
            
            assertThat(records.count()).isEqualTo(1);
        }
    }
}
```

---

## Production Best Practices

```
Spring Boot Kafka Producer Checklist:
┌──────────────────────────────────────────────────────────┐
│ [ ] Use application.yml for base config, Java for complex│
│ [ ] Enable idempotence for production                     │
│ [ ] Set acks=all with min.insync.replicas=2               │
│ [ ] Configure appropriate batch.size and linger.ms        │
│ [ ] Always handle send() results (callback or .get())     │
│ [ ] Use KafkaAdmin for topic auto-creation                │
│ [ ] Set client.id for monitoring identification           │
│ [ ] Enable producer metrics (MicrometerProducerListener)  │
│ [ ] Use transactions when sending to multiple topics      │
│ [ ] Create integration tests with @EmbeddedKafka          │
│ [ ] Configure proper serializer error handling            │
│ [ ] Set reasonable delivery.timeout.ms                    │
│ [ ] Use lz4 or zstd compression                          │
│ [ ] Add health check indicator                            │
└──────────────────────────────────────────────────────────┘
```

---

## Common Mistakes

### Mistake 1: Not Closing KafkaTemplate

```java
// BAD: Creating and abandoning KafkaTemplate
KafkaTemplate<String, Object> template = new KafkaTemplate<>(factory);
template.send("topic", "value");
// Template never closed → resource leak!

// GOOD: Let Spring manage lifecycle (use @Bean)
// Or explicitly destroy: template.destroy();
```

### Mistake 2: Mixing Transaction Scopes

```java
// BAD: Database and Kafka transaction independently
@Transactional  // Database transaction
public void createOrder(Order order) {
    orderRepository.save(order);  // Database commit
    kafkaTemplate.send("orders", order);  // Kafka send - not in same transaction!
}

// GOOD: Use ChainedTransactionManager or Outbox pattern
// See kafka-patterns for Outbox pattern implementation
```

---

## Interview Questions

### Q1: How does KafkaTemplate work internally?

**Answer:**
`KafkaTemplate` wraps the native `KafkaProducer`. When you call `send()`, it serializes the key and value, determines the partition (via partitioner), adds the record to the accumulator's partition buffer, and returns a `CompletableFuture`. A background sender thread batches records and sends them to brokers. The template manages the producer lifecycle and provides Spring-friendly features like `ProducerListener`, transaction support, and Micrometer metrics integration.

### Q2: How do you implement transactions in Spring Kafka?

**Answer:**
Configure a `KafkaTransactionManager` and set `transactionIdPrefix` on the `ProducerFactory`. Then use either `@Transactional("kafkaTransactionManager")` for declarative transactions or `kafkaTemplate.executeInTransaction()` for programmatic ones. All sends within the transaction are committed atomically. For combined database+Kafka transactions, use the Outbox pattern (write to database, publish from change data capture) rather than distributed transactions.

### Q3: How would you test a Kafka producer in Spring Boot?

**Answer:**
Three levels: (1) Unit test with mocked `KafkaTemplate` using Mockito; (2) Integration test with `@EmbeddedKafka` which starts an in-memory Kafka broker; (3) Integration test with Testcontainers which starts a real Kafka Docker container. `@EmbeddedKafka` is simpler and faster, while Testcontainers provides a more realistic environment. Always verify both successful sends and error handling paths.

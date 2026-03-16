# Kafka Consumer Spring Boot Integration - Complete Guide

## Table of Contents
1. [Introduction](#introduction)
2. [Spring Kafka Consumer Setup](#spring-kafka-consumer-setup)
3. [@KafkaListener Deep Dive](#kafkalistener-deep-dive)
4. [Message Conversion](#message-conversion)
5. [Error Handling](#error-handling)
6. [Retry and Recovery](#retry-and-recovery)
7. [Container Configuration](#container-configuration)
8. [Lifecycle Management](#lifecycle-management)
9. [Batch Listeners](#batch-listeners)
10. [Testing Consumers](#testing-consumers)
11. [Production Configuration](#production-configuration)
12. [Common Mistakes](#common-mistakes)
13. [Interview Questions](#interview-questions)

---

## Introduction

Spring Kafka provides the `@KafkaListener` annotation and `ConcurrentMessageListenerContainer` for consuming Kafka messages. This guide covers complete integration patterns for production Spring Boot applications.

---

## Spring Kafka Consumer Setup

### Dependencies and Configuration

```yaml
# application.yml
spring:
  kafka:
    bootstrap-servers: broker1:9092,broker2:9092
    consumer:
      group-id: order-service
      auto-offset-reset: earliest
      enable-auto-commit: false
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.example.model,com.example.events"
        spring.json.use.type.headers: true
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

---

## @KafkaListener Deep Dive

### Basic Usage

```java
@Component
public class OrderConsumer {

    // Simple consumer
    @KafkaListener(topics = "orders", groupId = "order-group")
    public void consume(Order order) {
        orderService.process(order);
    }

    // With full record access
    @KafkaListener(topics = "orders", groupId = "order-group-v2")
    public void consumeRecord(ConsumerRecord<String, Order> record) {
        log.info("Topic: {}, Partition: {}, Offset: {}, Key: {}",
            record.topic(), record.partition(), 
            record.offset(), record.key());
        orderService.process(record.value());
    }

    // With headers
    @KafkaListener(topics = "orders", groupId = "order-group-v3")
    public void consumeWithHeaders(
            @Payload Order order,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
        
        log.info("Order {} received from {}:{} at offset {}",
            order.getId(), topic, partition, offset);
        orderService.process(order);
    }

    // Multiple topics
    @KafkaListener(topics = {"orders", "returns"}, groupId = "order-lifecycle")
    public void consumeMultipleTopics(ConsumerRecord<String, Object> record) {
        switch (record.topic()) {
            case "orders" -> handleOrder((Order) record.value());
            case "returns" -> handleReturn((Return) record.value());
        }
    }

    // Regex pattern
    @KafkaListener(topicPattern = "order-.*", groupId = "order-pattern-group")
    public void consumePattern(ConsumerRecord<String, Object> record) {
        log.info("Matched topic: {}", record.topic());
    }

    // Specific partitions
    @KafkaListener(
        topicPartitions = @TopicPartition(
            topic = "orders",
            partitions = {"0", "1"}
        ),
        groupId = "partition-specific"
    )
    public void consumeSpecificPartitions(Order order) {
        orderService.process(order);
    }
}
```

---

## Message Conversion

### JSON Deserialization

```java
@Configuration
public class ConsumerConfig {

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(org.apache.kafka.clients.consumer.ConsumerConfig
            .BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(org.apache.kafka.clients.consumer.ConsumerConfig
            .KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(org.apache.kafka.clients.consumer.ConsumerConfig
            .VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        
        // Trust specific packages for deserialization
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.*");
        
        // Use type headers from producer
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);
        
        // Default type if no header present
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "com.example.model.Order");
        
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

### Custom Deserializer

```java
public class OrderDeserializer implements Deserializer<Order> {
    
    private final ObjectMapper mapper = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public Order deserialize(String topic, byte[] data) {
        try {
            return mapper.readValue(data, Order.class);
        } catch (Exception e) {
            log.error("Failed to deserialize Order from topic {}", topic, e);
            return null; // Or throw to trigger error handler
        }
    }
}
```

---

## Error Handling

### Default Error Handler

```java
@Configuration
public class ErrorHandlerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            kafkaListenerContainerFactory(ConsumerFactory<String, Object> cf) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        
        // Default error handler with backoff
        factory.setCommonErrorHandler(new DefaultErrorHandler(
            new FixedBackOff(1000L, 3L)  // 1 second between retries, 3 attempts
        ));
        
        return factory;
    }
}
```

### Custom Error Handler with DLQ

```java
@Configuration
public class DLQErrorHandlerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            kafkaListenerContainerFactory(
                ConsumerFactory<String, Object> cf,
                KafkaTemplate<String, Object> template) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        
        // Dead letter publishing recoverer
        DeadLetterPublishingRecoverer recoverer = 
            new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(
                    record.topic() + ".DLQ", record.partition()));
        
        // Retry 3 times with exponential backoff, then send to DLQ
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
            recoverer,
            new ExponentialBackOff(1000L, 2.0)  // 1s, 2s, 4s
        );
        
        // Don't retry these exceptions (non-retriable)
        errorHandler.addNotRetryableExceptions(
            SerializationException.class,
            DeserializationException.class,
            ClassCastException.class
        );
        
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
```

---

## Retry and Recovery

### Spring Retry with @RetryableTopic

```java
@Component
public class RetryableOrderConsumer {

    @RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
        dltStrategy = DltStrategy.FAIL_ON_ERROR,
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        include = {RetryableException.class, TimeoutException.class}
    )
    @KafkaListener(topics = "orders", groupId = "retryable-group")
    public void processOrder(Order order) {
        // If this throws a RetryableException:
        // Attempt 1: orders (original)
        // Attempt 2: orders-retry-0 (after 1s)
        // Attempt 3: orders-retry-1 (after 2s)
        // Attempt 4: orders-retry-2 (after 4s)
        // Finally:   orders-dlt (dead letter topic)
        orderService.process(order);
    }

    @DltHandler
    public void handleDlt(Order order,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String error) {
        log.error("DLT received: order={}, topic={}, error={}", 
            order.getId(), topic, error);
        // Alert, store for manual review, etc.
    }
}
```

---

## Container Configuration

### ConcurrentKafkaListenerContainerFactory

```java
@Configuration
public class ContainerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            kafkaListenerContainerFactory(ConsumerFactory<String, Object> cf) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        
        // Concurrency (number of consumer threads)
        factory.setConcurrency(6);
        
        // Acknowledgment mode
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        
        // Idle event after no records for 30 seconds
        factory.getContainerProperties().setIdleEventInterval(30000L);
        
        // Graceful shutdown timeout
        factory.getContainerProperties().setShutdownTimeout(30000L);
        
        // Observation (tracing)
        factory.getContainerProperties().setObservationEnabled(true);
        
        return factory;
    }
}
```

---

## Lifecycle Management

### Start/Stop Consumers Dynamically

```java
@Service
public class ConsumerLifecycleService {

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    // Stop a specific listener
    public void stopConsumer(String listenerId) {
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container != null && container.isRunning()) {
            container.stop();
            log.info("Stopped consumer: {}", listenerId);
        }
    }

    // Start a specific listener
    public void startConsumer(String listenerId) {
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container != null && !container.isRunning()) {
            container.start();
            log.info("Started consumer: {}", listenerId);
        }
    }

    // Pause/Resume (keep group membership, stop processing)
    public void pauseConsumer(String listenerId) {
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container != null) {
            container.pause();
        }
    }

    public void resumeConsumer(String listenerId) {
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container != null) {
            container.resume();
        }
    }
}

// Usage with listener ID
@KafkaListener(id = "orderConsumer", topics = "orders", groupId = "order-group")
public void processOrder(Order order) { ... }
```

---

## Batch Listeners

```java
@Configuration
public class BatchConfig {
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            batchFactory(ConsumerFactory<String, Object> cf) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        factory.setBatchListener(true);
        factory.setConcurrency(6);
        return factory;
    }
}

@Component
public class BatchOrderConsumer {

    @KafkaListener(topics = "orders", groupId = "batch-group",
                   containerFactory = "batchFactory")
    public void processBatch(List<ConsumerRecord<String, Order>> records,
                             Acknowledgment ack) {
        log.info("Received batch of {} orders", records.size());
        
        List<Order> orders = records.stream()
            .map(ConsumerRecord::value)
            .toList();
        
        orderRepository.saveAll(orders);
        ack.acknowledge();
    }
}
```

---

## Testing Consumers

### Unit Test

```java
@ExtendWith(MockitoExtension.class)
class OrderConsumerTest {

    @Mock
    private OrderService orderService;

    @InjectMocks
    private OrderConsumer consumer;

    @Test
    void shouldProcessOrder() {
        Order order = new Order("ORD-123", "CREATED");
        consumer.processOrder(order);
        verify(orderService).process(order);
    }
}
```

### Integration Test with @EmbeddedKafka

```java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = "orders")
class OrderConsumerIntegrationTest {

    @Autowired
    private KafkaTemplate<String, Order> kafkaTemplate;

    @SpyBean
    private OrderConsumer orderConsumer;

    @Test
    void shouldConsumeOrder() throws Exception {
        Order order = new Order("ORD-123", "CREATED");
        
        kafkaTemplate.send("orders", order.getId(), order).get();
        
        // Wait for consumer to process
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> 
                verify(orderConsumer).processOrder(any(Order.class)));
    }
}
```

---

## Production Configuration

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS}
    consumer:
      group-id: ${spring.application.name}
      auto-offset-reset: earliest
      enable-auto-commit: false
      properties:
        max.poll.records: 500
        max.poll.interval.ms: 300000
        session.timeout.ms: 45000
        heartbeat.interval.ms: 3000
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        spring.json.trusted.packages: "com.example.*"
    listener:
      concurrency: ${KAFKA_CONSUMER_CONCURRENCY:6}
      ack-mode: manual_immediate
      type: batch
```

---

## Common Mistakes

### Mistake 1: Not Setting Trusted Packages

```yaml
# BAD: Deserialization fails with "not in the trusted packages"
# No trusted packages configured

# GOOD: Explicitly set trusted packages
spring.kafka.consumer.properties.spring.json.trusted.packages: "com.example.*"
# Or trust all (less secure):
spring.kafka.consumer.properties.spring.json.trusted.packages: "*"
```

### Mistake 2: Blocking in Listener Without Timeout

```java
// BAD: External call without timeout
@KafkaListener(topics = "orders")
public void process(Order order) {
    externalService.call(order);  // May hang forever!
}

// GOOD: Always use timeouts
@KafkaListener(topics = "orders")
public void process(Order order) {
    try {
        externalService.callWithTimeout(order, Duration.ofSeconds(30));
    } catch (TimeoutException e) {
        throw new RetryableException("External service timeout", e);
    }
}
```

---

## Interview Questions

### Q1: How does @KafkaListener work internally?

**Answer:**
`@KafkaListener` is processed by `KafkaListenerAnnotationBeanPostProcessor`, which creates a `MessageListenerContainer` (specifically `ConcurrentMessageListenerContainer`) for each annotated method. The container creates N consumer threads (based on `concurrency`), each running its own `KafkaConsumer` instance within the specified consumer group. Messages are deserialized and dispatched to the annotated method. The container manages the poll loop, offset commits, error handling, and lifecycle.

### Q2: How do you implement retry with DLQ in Spring Kafka?

**Answer:**
Two approaches: (1) Use `@RetryableTopic` which automatically creates retry topics and DLT, with configurable attempts, backoff, and exception filtering; (2) Configure `DefaultErrorHandler` with a `DeadLetterPublishingRecoverer` on the container factory. The first is simpler (annotation-based), the second gives more control. Both support exponential backoff, non-retriable exception lists, and custom recovery logic via `@DltHandler`.

### Q3: How would you manage consumer lifecycle in a Spring Boot application?

**Answer:**
Use `KafkaListenerEndpointRegistry` to programmatically start, stop, pause, and resume consumers by their listener ID. Set `autoStartup=false` on `@KafkaListener` for consumers that shouldn't start automatically. Use `container.pause()` / `container.resume()` to temporarily stop processing while maintaining group membership (avoids rebalance). This is useful for maintenance windows, circuit breaker patterns, or dynamic scaling.

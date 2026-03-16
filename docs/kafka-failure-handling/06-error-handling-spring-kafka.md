# Spring Kafka Error Handling - Complete Guide

## Table of Contents
1. [Introduction](#introduction)
2. [Error Handler Hierarchy](#error-handler-hierarchy)
3. [DefaultErrorHandler](#defaulterrorhandler)
4. [CommonErrorHandler Interface](#commonerrorhandler-interface)
5. [Error Handling with Batch Listeners](#batch-error-handling)
6. [Deserialization Error Handling](#deserialization-errors)
7. [Custom Error Handlers](#custom-error-handlers)
8. [Global Error Handling](#global-error-handling)
9. [Error Handling with Transactions](#transaction-error-handling)
10. [Production Configuration](#production-configuration)
11. [Common Mistakes](#common-mistakes)
12. [Interview Questions](#interview-questions)

---

## Introduction

Spring Kafka provides a comprehensive error handling framework that covers deserialization errors, processing failures, and recovery mechanisms. Understanding the error handling hierarchy and available options is essential for building resilient consumers.

---

## Error Handler Hierarchy

```
Spring Kafka Error Handling Hierarchy:

CommonErrorHandler (interface)
  └── DefaultErrorHandler
       ├── BackOff strategy (FixedBackOff, ExponentialBackOff)
       ├── ConsumerRecordRecoverer
       │    └── DeadLetterPublishingRecoverer
       ├── Not-retriable exceptions list
       └── RetryListener (optional)

@RetryableTopic (annotation-based)
  ├── Retry topics (topic-retry-0, topic-retry-1, ...)
  ├── DltHandler
  └── Backoff configuration

Container-level:
  factory.setCommonErrorHandler(errorHandler);

Method-level:
  @KafkaListener(errorHandler = "myErrorHandler")
```

---

## DefaultErrorHandler

### Configuration Options

```java
@Bean
public DefaultErrorHandler errorHandler(
        KafkaTemplate<String, Object> template) {
    
    // Recovery: Send to DLQ after retries exhausted
    DeadLetterPublishingRecoverer recoverer = 
        new DeadLetterPublishingRecoverer(template,
            (record, ex) -> new TopicPartition(
                record.topic() + ".DLQ", record.partition()));
    
    // Backoff: Exponential with max retries
    ExponentialBackOffWithMaxRetries backoff = 
        new ExponentialBackOffWithMaxRetries(5);
    backoff.setInitialInterval(1000);    // 1s
    backoff.setMultiplier(2.0);           // 1s, 2s, 4s, 8s, 16s
    backoff.setMaxInterval(30000);        // Cap at 30s
    
    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backoff);
    
    // Non-retriable exceptions (go directly to DLQ)
    handler.addNotRetryableExceptions(
        DeserializationException.class,
        SerializationException.class,
        ClassCastException.class,
        NullPointerException.class,
        IllegalArgumentException.class
    );
    
    // Retriable exceptions only (all others go to DLQ)
    // handler.addRetryableExceptions(
    //     TimeoutException.class,
    //     ConnectException.class
    // );
    
    // Retry listener for logging/metrics
    handler.setRetryListeners((record, ex, deliveryAttempt) -> {
        log.warn("Retry attempt {} for topic={} partition={} offset={}",
            deliveryAttempt, record.topic(), record.partition(), record.offset());
    });
    
    return handler;
}
```

---

## CommonErrorHandler Interface

```java
// Custom error handler implementation
@Component
public class CustomErrorHandler implements CommonErrorHandler {

    @Autowired
    private MeterRegistry meterRegistry;

    @Override
    public boolean handleOne(Exception thrownException,
                             ConsumerRecord<?, ?> record,
                             Consumer<?, ?> consumer,
                             MessageListenerContainer container) {
        
        log.error("Error processing record: topic={}, partition={}, offset={}",
            record.topic(), record.partition(), record.offset(), thrownException);
        
        meterRegistry.counter("kafka.consumer.error",
            "topic", record.topic(),
            "exception", thrownException.getClass().getSimpleName()
        ).increment();
        
        if (isNonRetriable(thrownException)) {
            sendToDLQ(record, thrownException);
            return true; // Error handled, continue with next record
        }
        
        return false; // Not handled, let default behavior take over
    }

    @Override
    public void handleBatch(Exception thrownException,
                            ConsumerRecords<?, ?> data,
                            Consumer<?, ?> consumer,
                            MessageListenerContainer container,
                            Runnable invokeListener) {
        // For batch listeners
        log.error("Batch processing error", thrownException);
        // You could retry the entire batch or send all to DLQ
    }
}
```

---

## Error Handling with Batch Listeners

```java
@Configuration
public class BatchErrorConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            batchFactory(ConsumerFactory<String, Object> cf) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        factory.setBatchListener(true);
        
        // For batch listeners, use CommonContainerStoppingErrorHandler
        // or implement custom batch error handling
        factory.setCommonErrorHandler(new DefaultErrorHandler(
            (record, ex) -> {
                log.error("Failed record in batch: {}", record, ex);
            },
            new FixedBackOff(1000L, 2L)
        ));
        
        return factory;
    }
}

@Component
public class BatchConsumerWithErrorHandling {

    @KafkaListener(topics = "orders", groupId = "batch-err-group",
                   containerFactory = "batchFactory")
    public void processBatch(List<ConsumerRecord<String, Order>> records,
                             Acknowledgment ack) {
        List<ConsumerRecord<String, Order>> failed = new ArrayList<>();
        
        for (ConsumerRecord<String, Order> record : records) {
            try {
                processOrder(record.value());
            } catch (Exception e) {
                failed.add(record);
                log.error("Failed to process order at offset {}", 
                    record.offset(), e);
            }
        }
        
        // Send failed records to DLQ
        for (ConsumerRecord<String, Order> failedRecord : failed) {
            sendToDLQ(failedRecord);
        }
        
        // Acknowledge the entire batch (good records processed, bad ones in DLQ)
        ack.acknowledge();
    }
}
```

---

## Deserialization Error Handling

```java
@Configuration
public class DeserializationErrorConfig {

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        
        // ErrorHandlingDeserializer wraps actual deserializer
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
            JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.*");
        
        // Custom function for handling failed deserialization
        config.put(ErrorHandlingDeserializer.VALUE_FUNCTION,
            (FailedDeserializationFunction<Object>) info -> {
                log.error("Deserialization failed for topic {}: {}", 
                    info.getTopic(), new String(info.getData()));
                return null; // Return null, let consumer handle
            });
        
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

---

## Custom Error Handlers

### Method-Level Error Handler

```java
@Component("orderErrorHandler")
public class OrderErrorHandler implements KafkaListenerErrorHandler {

    @Override
    public Object handleError(Message<?> message, ListenerExecutionFailedException ex) {
        log.error("Error in order listener: {}", ex.getMessage());
        
        ConsumerRecord<?, ?> record = message.getHeaders()
            .get(KafkaHeaders.RAW_DATA, ConsumerRecord.class);
        
        if (record != null) {
            log.error("Failed record: topic={}, partition={}, offset={}", 
                record.topic(), record.partition(), record.offset());
        }
        
        // Return value is sent as reply (if reply topic configured)
        return null;
    }
}

// Usage
@KafkaListener(topics = "orders", errorHandler = "orderErrorHandler")
public void process(Order order) {
    orderService.process(order);
}
```

---

## Global Error Handling

```java
@Configuration
public class GlobalKafkaErrorConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            kafkaListenerContainerFactory(
                ConsumerFactory<String, Object> cf,
                KafkaTemplate<String, Object> template,
                MeterRegistry meterRegistry) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(6);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        
        // Comprehensive error handler
        DeadLetterPublishingRecoverer recoverer = 
            new DeadLetterPublishingRecoverer(template);
        
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
            recoverer,
            new ExponentialBackOff(1000L, 2.0));
        
        // Non-retriable exceptions
        errorHandler.addNotRetryableExceptions(
            DeserializationException.class,
            SerializationException.class,
            ClassCastException.class
        );
        
        // Retry listener for metrics
        errorHandler.setRetryListeners((record, ex, attempt) -> {
            meterRegistry.counter("kafka.retry",
                "topic", record.topic(),
                "attempt", String.valueOf(attempt)
            ).increment();
        });
        
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
```

---

## Production Configuration

```yaml
# Complete production error handling config
spring:
  kafka:
    consumer:
      properties:
        # Error handling deserializers
        value.deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.trusted.packages: "com.example.*"
    listener:
      ack-mode: manual_immediate
      concurrency: 6
```

---

## Common Mistakes

### Mistake 1: Using Deprecated SeekToCurrentErrorHandler

```java
// BAD: Deprecated in Spring Kafka 2.8+
factory.setErrorHandler(new SeekToCurrentErrorHandler());

// GOOD: Use DefaultErrorHandler
factory.setCommonErrorHandler(new DefaultErrorHandler());
```

### Mistake 2: Not Differentiating Error Types

```java
// BAD: Same handling for all errors
factory.setCommonErrorHandler(new DefaultErrorHandler(
    recoverer, new FixedBackOff(1000L, 3L)
));
// Retries deserialization errors too (will never succeed!)

// GOOD: Skip non-retriable errors
DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backoff);
handler.addNotRetryableExceptions(DeserializationException.class);
```

---

## Interview Questions

### Q1: Explain the Spring Kafka error handling hierarchy.

**Answer:**
Spring Kafka's error handling works at multiple levels: (1) **Deserializer level**: `ErrorHandlingDeserializer` catches deserialization failures before they reach the listener; (2) **Container level**: `CommonErrorHandler` (configured on the factory) handles all exceptions from listeners, with `DefaultErrorHandler` providing retry and DLQ capabilities; (3) **Method level**: `@KafkaListener(errorHandler = ...)` for listener-specific error handling; (4) **Topic level**: `@RetryableTopic` for non-blocking retry via separate topics. Each level can be customized independently.

### Q2: How do you handle different types of errors differently in Spring Kafka?

**Answer:**
Use `DefaultErrorHandler`'s `addNotRetryableExceptions()` to classify which errors should skip retries and go directly to DLQ (e.g., `DeserializationException`, `ClassCastException`). All other exceptions are retried according to the configured `BackOff` strategy. For finer control, implement `CommonErrorHandler` to inspect the exception type and apply different strategies: retry for transient errors, DLQ for permanent errors, pause consumer for systemic errors (via circuit breaker integration).

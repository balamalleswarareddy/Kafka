# Kafka Producer Error Handling - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [Types of Producer Errors](#types-of-producer-errors)
3. [Retriable vs Non-Retriable Errors](#retriable-vs-non-retriable-errors)
4. [Error Handling Patterns](#error-handling-patterns)
5. [Callback-Based Error Handling](#callback-based-error-handling)
6. [Dead Letter Queue for Producers](#dead-letter-queue-for-producers)
7. [Circuit Breaker Pattern](#circuit-breaker-pattern)
8. [Monitoring and Alerting](#monitoring-and-alerting)
9. [Spring Boot Error Handling](#spring-boot-error-handling)
10. [Common Mistakes](#common-mistakes)
11. [Interview Questions](#interview-questions)

---

## Introduction

Proper error handling in Kafka producers is essential for building reliable event-driven systems. Understanding the different types of errors and how to handle each one is critical for production applications.

---

## Types of Producer Errors

```
Producer Error Categories:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  1. SERIALIZATION ERRORS                                  │
│     SerializationException                                │
│     - Invalid data for serializer                         │
│     - Schema mismatch (Avro/Protobuf)                     │
│     - NOT retriable                                       │
│                                                           │
│  2. NETWORK/BROKER ERRORS                                 │
│     NetworkException, TimeoutException                    │
│     - Broker unreachable, connection reset                │
│     - Request timeout                                     │
│     - Usually retriable                                   │
│                                                           │
│  3. TOPIC/PARTITION ERRORS                                │
│     UnknownTopicOrPartitionException                      │
│     NotLeaderOrFollowerException                          │
│     - Topic doesn't exist, wrong leader                   │
│     - Retriable (metadata refresh may fix)                │
│                                                           │
│  4. AUTHORIZATION ERRORS                                  │
│     TopicAuthorizationException                           │
│     - Producer not authorized to write                    │
│     - NOT retriable (config change needed)                │
│                                                           │
│  5. MESSAGE ERRORS                                        │
│     RecordTooLargeException                               │
│     - Message exceeds max.message.bytes                   │
│     - NOT retriable (message must be reduced)             │
│                                                           │
│  6. BUFFER/RESOURCE ERRORS                                │
│     BufferExhaustedException, TimeoutException             │
│     - buffer.memory full, max.block.ms exceeded           │
│     - Application-level issue                             │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Retriable vs Non-Retriable Errors

```
┌────────────────────────┬─────────────────────────────────┐
│ RETRIABLE              │ NON-RETRIABLE                    │
│ (Producer auto-retries)│ (Must handle in application)     │
├────────────────────────┼─────────────────────────────────┤
│ NetworkException       │ SerializationException           │
│ NotLeaderOrFollower    │ RecordTooLargeException          │
│ LeaderNotAvailable     │ TopicAuthorizationException      │
│ UnknownTopicOrPartition│ InvalidTopicException            │
│ NotEnoughReplicas      │ OffsetMetadataTooLargeException  │
│ TimeoutException       │ RecordBatchTooLargeException     │
│ CorruptRecordException │ UnknownServerException           │
│ NotController          │                                  │
└────────────────────────┴─────────────────────────────────┘

Retriable errors are automatically retried by the producer
based on retries and delivery.timeout.ms configuration.
Non-retriable errors fail immediately and must be handled
by application code.
```

---

## Error Handling Patterns

### Pattern 1: Async with Callback

```java
@Service
public class ResilientProducer {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public void send(String topic, String key, Object value) {
        kafkaTemplate.send(topic, key, value)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    handleSendError(topic, key, value, ex);
                } else {
                    RecordMetadata metadata = result.getRecordMetadata();
                    log.info("Sent to {}:{} offset={}",
                        metadata.topic(), metadata.partition(), metadata.offset());
                }
            });
    }

    private void handleSendError(String topic, String key, Object value, 
                                  Throwable ex) {
        Throwable cause = ex.getCause();
        
        if (cause instanceof RecordTooLargeException) {
            log.error("Message too large for topic {}, key={}", topic, key);
            sendToDeadLetter(topic, key, value, cause);
        } else if (cause instanceof SerializationException) {
            log.error("Serialization failed for topic {}", topic, cause);
            sendToDeadLetter(topic, key, value, cause);
        } else if (cause instanceof TopicAuthorizationException) {
            log.error("Not authorized to write to {}", topic);
            alertOps("Authorization failure for topic: " + topic);
        } else {
            // All retries exhausted for retriable errors
            log.error("Send failed after all retries for {}", topic, cause);
            sendToDeadLetter(topic, key, value, cause);
        }
    }
}
```

### Pattern 2: Synchronous with Try-Catch

```java
public SendResult<String, Object> sendSync(String topic, String key, 
                                            Object value) {
    try {
        return kafkaTemplate.send(topic, key, value)
            .get(30, TimeUnit.SECONDS);  // Block with timeout
    } catch (ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof RetriableException) {
            log.warn("Retriable error, producer retries exhausted", cause);
            throw new ProducerException("Send failed after retries", cause);
        }
        throw new ProducerException("Non-retriable send error", cause);
    } catch (TimeoutException e) {
        throw new ProducerException("Send timed out", e);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new ProducerException("Send interrupted", e);
    }
}
```

---

## Dead Letter Queue for Producers

```java
@Service
public class ProducerDLQService {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private KafkaTemplate<String, String> dlqTemplate;

    public void sendWithDLQ(String topic, String key, Object value) {
        kafkaTemplate.send(topic, key, value)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    sendToDeadLetter(topic, key, value, ex);
                }
            });
    }

    private void sendToDeadLetter(String topic, String key, Object value,
                                   Throwable error) {
        String dlqTopic = topic + ".DLQ";
        
        Map<String, Object> dlqPayload = Map.of(
            "originalTopic", topic,
            "originalKey", key != null ? key : "null",
            "payload", value.toString(),
            "error", error.getMessage(),
            "errorType", error.getClass().getSimpleName(),
            "timestamp", Instant.now().toString()
        );
        
        try {
            String json = new ObjectMapper().writeValueAsString(dlqPayload);
            dlqTemplate.send(dlqTopic, key, json)
                .whenComplete((r, e) -> {
                    if (e != null) {
                        log.error("Failed to send to DLQ! Original topic={}, key={}",
                            topic, key, e);
                        // Last resort: log to file/database
                        logToFallback(dlqPayload);
                    }
                });
        } catch (Exception e) {
            log.error("DLQ serialization failed", e);
        }
    }
}
```

---

## Circuit Breaker Pattern

```java
@Service
public class CircuitBreakerProducer {
    
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicLong lastFailureTime = new AtomicLong(0);
    
    private static final int FAILURE_THRESHOLD = 10;
    private static final long RECOVERY_TIME_MS = 30000;  // 30 seconds
    
    enum State { CLOSED, OPEN, HALF_OPEN }
    
    private volatile State state = State.CLOSED;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public void send(String topic, String key, Object value) {
        if (state == State.OPEN) {
            if (System.currentTimeMillis() - lastFailureTime.get() > RECOVERY_TIME_MS) {
                state = State.HALF_OPEN;
                log.info("Circuit breaker HALF_OPEN, attempting recovery");
            } else {
                throw new CircuitBreakerOpenException("Circuit breaker is OPEN");
            }
        }

        kafkaTemplate.send(topic, key, value)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    onFailure();
                } else {
                    onSuccess();
                }
            });
    }

    private void onFailure() {
        int count = failureCount.incrementAndGet();
        lastFailureTime.set(System.currentTimeMillis());
        
        if (count >= FAILURE_THRESHOLD && state == State.CLOSED) {
            state = State.OPEN;
            log.error("Circuit breaker OPENED after {} failures", count);
        }
    }

    private void onSuccess() {
        if (state == State.HALF_OPEN) {
            state = State.CLOSED;
            failureCount.set(0);
            log.info("Circuit breaker CLOSED after recovery");
        }
    }
}
```

---

## Monitoring and Alerting

```java
@Component
public class ProducerErrorMonitor {

    @Autowired
    private MeterRegistry meterRegistry;

    public void recordError(String topic, String errorType) {
        meterRegistry.counter("kafka.producer.errors",
            "topic", topic,
            "errorType", errorType
        ).increment();
    }

    public void recordDLQ(String originalTopic) {
        meterRegistry.counter("kafka.producer.dlq",
            "originalTopic", originalTopic
        ).increment();
    }
}
```

---

## Spring Boot Error Handling

### Global Producer Interceptor

```java
@Component
public class ProducerErrorInterceptor implements ProducerInterceptor<String, Object> {

    @Override
    public ProducerRecord<String, Object> onSend(ProducerRecord<String, Object> record) {
        // Add tracing headers, validate, etc.
        record.headers().add("sent-at",
            Instant.now().toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            log.error("Producer error: topic={}, error={}", 
                metadata != null ? metadata.topic() : "unknown",
                exception.getMessage());
        }
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}
```

### ProducerListener for Spring

```java
@Component
public class GlobalProducerListener implements ProducerListener<String, Object> {

    @Override
    public void onSuccess(ProducerRecord<String, Object> record,
                          RecordMetadata metadata) {
        log.debug("Sent: topic={} partition={} offset={}",
            metadata.topic(), metadata.partition(), metadata.offset());
    }

    @Override
    public void onError(ProducerRecord<String, Object> record,
                        RecordMetadata metadata, Exception exception) {
        log.error("Send failed: topic={} key={} error={}",
            record.topic(), record.key(), exception.getMessage());
    }
}

@Configuration
public class ProducerListenerConfig {
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> pf,
            GlobalProducerListener listener) {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(pf);
        template.setProducerListener(listener);
        return template;
    }
}
```

---

## Common Mistakes

### Mistake 1: Ignoring Send Result

```java
// BAD: Fire and forget with no error handling
kafkaTemplate.send("orders", order);
// If send fails, you'll never know!

// GOOD: Always handle the result
kafkaTemplate.send("orders", order)
    .whenComplete((result, ex) -> {
        if (ex != null) {
            log.error("Failed to send order", ex);
            fallbackHandler.handle(order, ex);
        }
    });
```

### Mistake 2: Catching Wrong Exception Type

```java
// BAD: Only catching RuntimeException
try {
    kafkaTemplate.send("orders", order).get();
} catch (RuntimeException e) {
    // Misses ExecutionException wrapping the actual Kafka error
}

// GOOD: Catch ExecutionException and unwrap
try {
    kafkaTemplate.send("orders", order).get();
} catch (ExecutionException e) {
    Throwable cause = e.getCause();  // The actual Kafka exception
    handleKafkaError(cause);
}
```

---

## Interview Questions

### Q1: How does the Kafka producer handle retriable errors?

**Answer:**
When a retriable error occurs (e.g., `NetworkException`, `NotLeaderOrFollowerException`), the producer automatically retries the send. It will retry up to `retries` times or until `delivery.timeout.ms` is exceeded, waiting `retry.backoff.ms` between attempts. During retries, the producer refreshes metadata to discover new leaders. Non-retriable errors (e.g., `SerializationException`, `RecordTooLargeException`) fail immediately without retries.

### Q2: What happens when the producer's buffer is full?

**Answer:**
When `buffer.memory` is exhausted, the `send()` method blocks for up to `max.block.ms`. If space doesn't free up within that time, a `TimeoutException` is thrown. This is Kafka's back-pressure mechanism. Solutions include increasing `buffer.memory`, reducing production rate, or implementing application-level back-pressure (e.g., rate limiting incoming requests).

### Q3: How would you implement a producer dead letter queue?

**Answer:**
When a send fails after all retries, catch the error in the callback and serialize the failed message along with error metadata (original topic, key, error type, timestamp) to a dedicated DLQ topic (e.g., `orders.DLQ`). A separate consumer can process the DLQ for manual review, automated retry, or alerting. Always include a fallback (e.g., database or file logging) in case the DLQ send also fails.

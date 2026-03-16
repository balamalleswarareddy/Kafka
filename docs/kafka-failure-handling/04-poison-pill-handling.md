# Poison Pill Handling in Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [What is a Poison Pill?](#what-is-a-poison-pill)
3. [Types of Poison Pills](#types-of-poison-pills)
4. [Detection Strategies](#detection-strategies)
5. [Handling Strategies](#handling-strategies)
6. [Spring Kafka Poison Pill Handling](#spring-kafka-implementation)
7. [Prevention](#prevention)
8. [Common Mistakes](#common-mistakes)
9. [Interview Questions](#interview-questions)

---

## Introduction

A poison pill is a message that causes a consumer to fail consistently, regardless of how many times it retries. Without proper handling, a single poison pill can block an entire partition, preventing all subsequent messages from being processed.

---

## What is a Poison Pill?

```
Poison Pill Scenario:

Partition: [msg1, msg2, POISON, msg4, msg5, msg6, ...]
                         ▲
                         │
                    Consumer tries to process
                    FAILS every time
                    Retries endlessly
                    msg4, msg5, msg6 are BLOCKED!

Common causes:
  - Corrupted message bytes
  - Schema mismatch (producer updated schema, consumer hasn't)
  - Invalid JSON/Avro/Protobuf format
  - Missing required fields
  - Wrong message type sent to topic
  - Encoding issues (UTF-8 vs others)
  - Null key/value where not expected
```

---

## Types of Poison Pills

```
┌────────────────────────┬─────────────────────────────────┐
│ Type                   │ Example                          │
│───────────────────────│────────────────────────────────│
│ Deserialization failure│ Invalid JSON: {"name": "John     │
│                        │ (missing closing brace)          │
│                        │                                  │
│ Schema mismatch        │ Avro: Field 'email' not in       │
│                        │ consumer's schema                │
│                        │                                  │
│ Type mismatch          │ Expected Order, got String       │
│                        │                                  │
│ Null handling          │ Null value when non-null expected │
│                        │                                  │
│ Business validation    │ Order amount = -100 (impossible)  │
│                        │                                  │
│ Size violation         │ Message exceeds processing limit  │
│                        │                                  │
│ Encoding corruption    │ Binary garbage in text field      │
│                        │                                  │
└────────────────────────┴─────────────────────────────────┘
```

---

## Detection Strategies

### Deserialization Error Detection

```java
// Spring Kafka ErrorHandlingDeserializer
// Wraps the actual deserializer and catches errors

@Bean
public ConsumerFactory<String, Object> consumerFactory() {
    Map<String, Object> config = new HashMap<>();
    
    // Use ErrorHandlingDeserializer wrapper
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
        ErrorHandlingDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
        ErrorHandlingDeserializer.class);
    
    // Delegate to actual deserializers
    config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, 
        StringDeserializer.class);
    config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, 
        JsonDeserializer.class);
    
    // When deserialization fails:
    // - Record is still returned (with null value)
    // - Exception stored in header: DeserializationException
    // - Consumer can handle gracefully
    
    return new DefaultKafkaConsumerFactory<>(config);
}
```

---

## Handling Strategies

### Strategy 1: Skip and Log

```java
@KafkaListener(topics = "orders", groupId = "skip-group")
public void process(ConsumerRecord<String, Order> record, 
                    Acknowledgment ack) {
    if (record.value() == null) {
        log.warn("Poison pill detected at topic={} partition={} offset={}",
            record.topic(), record.partition(), record.offset());
        
        // Check for deserialization exception in headers
        Header exHeader = record.headers()
            .lastHeader(ErrorHandlingDeserializer.VALUE_DESERIALIZER_EXCEPTION_HEADER);
        if (exHeader != null) {
            log.error("Deserialization error: {}", new String(exHeader.value()));
        }
        
        ack.acknowledge(); // Skip the poison pill
        return;
    }
    
    orderService.process(record.value());
    ack.acknowledge();
}
```

### Strategy 2: Skip and Send to DLQ

```java
// Configure non-retriable exceptions to go directly to DLQ
@Bean
public DefaultErrorHandler errorHandler(
        DeadLetterPublishingRecoverer recoverer) {
    
    DefaultErrorHandler handler = new DefaultErrorHandler(
        recoverer, new FixedBackOff(1000L, 3L));
    
    // These exceptions skip retry, go straight to DLQ
    handler.addNotRetryableExceptions(
        DeserializationException.class,
        SerializationException.class,
        ClassCastException.class,
        InvalidFormatException.class
    );
    
    return handler;
}
```

### Strategy 3: Quarantine Topic

```java
@Service
public class PoisonPillHandler {
    
    @Autowired
    private KafkaTemplate<byte[], byte[]> rawTemplate;

    public void quarantine(ConsumerRecord<?, ?> record, Exception error) {
        // Send raw bytes to quarantine topic
        ProducerRecord<byte[], byte[]> quarantineRecord = 
            new ProducerRecord<>(
                "quarantine-" + record.topic(),
                record.partition(),
                (byte[]) record.key(),
                record.serializedValueSize() > 0 ? 
                    new byte[0] : (byte[]) record.value()
            );
        
        // Add context headers
        quarantineRecord.headers()
            .add("quarantine-reason", error.getMessage().getBytes())
            .add("quarantine-source-topic", record.topic().getBytes())
            .add("quarantine-source-offset", 
                 String.valueOf(record.offset()).getBytes())
            .add("quarantine-timestamp", 
                 Instant.now().toString().getBytes());
        
        rawTemplate.send(quarantineRecord);
    }
}
```

---

## Spring Kafka Implementation

### Complete Poison Pill Handling Setup

```java
@Configuration
public class PoisonPillConfig {

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        
        // Error-handling deserializers
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            ErrorHandlingDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS,
            StringDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
            JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.*");
        
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            factory(ConsumerFactory<String, Object> cf,
                   KafkaTemplate<String, Object> template) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        
        // DLQ for poison pills and other failures
        DeadLetterPublishingRecoverer recoverer = 
            new DeadLetterPublishingRecoverer(template);
        
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
            recoverer, new ExponentialBackOff(1000L, 2.0));
        
        // Poison pills go directly to DLQ (no retry)
        errorHandler.addNotRetryableExceptions(
            DeserializationException.class,
            SerializationException.class,
            ClassCastException.class
        );
        
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
```

---

## Prevention

```
Preventing Poison Pills:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  1. Schema Registry                                       │
│     - Validate message format before producing            │
│     - Schema compatibility checks                         │
│     - Reject incompatible messages at write time          │
│                                                           │
│  2. Producer-Side Validation                              │
│     - Validate messages before sending                    │
│     - Use proper serializers                              │
│     - Test serialization in unit tests                    │
│                                                           │
│  3. Contract Testing                                      │
│     - Producer and consumer agree on message format       │
│     - Version message schemas                             │
│     - Consumer tests with producer message samples        │
│                                                           │
│  4. Canary Deployment                                     │
│     - Deploy consumer changes to small subset first       │
│     - Monitor for deserialization errors                  │
│     - Roll back if errors detected                       │
│                                                           │
│  5. Tolerant Reader Pattern                               │
│     - @JsonIgnoreProperties(ignoreUnknown = true)         │
│     - Handle missing fields gracefully                    │
│     - Accept both old and new format                      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Common Mistakes

### Mistake 1: No Deserialization Error Handling

```java
// BAD: Raw deserializer without error handling
config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
// One bad message → consumer crash loop!

// GOOD: ErrorHandlingDeserializer wrapper
config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
    ErrorHandlingDeserializer.class);
config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
    JsonDeserializer.class);
```

---

## Interview Questions

### Q1: What is a poison pill in Kafka and how do you handle it?

**Answer:**
A poison pill is a message that consistently causes consumer processing to fail (e.g., corrupted data, schema mismatch, invalid format). Without handling, it blocks all subsequent messages in the partition. Handling strategies: (1) Use `ErrorHandlingDeserializer` to catch deserialization failures gracefully; (2) Configure `DefaultErrorHandler` with non-retriable exceptions that go directly to DLQ; (3) Implement the Tolerant Reader pattern (`@JsonIgnoreProperties(ignoreUnknown=true)`); (4) Use Schema Registry for format validation at write time.

### Q2: How would you prevent poison pills in a production system?

**Answer:**
Prevention is multi-layered: (1) **Schema Registry** to validate message format at the producer side; (2) **Contract testing** between producer and consumer for message format agreement; (3) **Tolerant Reader pattern** in consumers (ignore unknown fields, handle nulls); (4) **ErrorHandlingDeserializer** to gracefully handle any deserialization failures; (5) **Canary deployments** to detect compatibility issues before full rollout; (6) **Schema evolution** with backward/forward compatibility guarantees.

# At-Least-Once Delivery in Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [How At-Least-Once Works](#how-it-works)
3. [Producer-Side At-Least-Once](#producer-side)
4. [Consumer-Side At-Least-Once](#consumer-side)
5. [Idempotent Processing Patterns](#idempotent-processing)
6. [Deduplication Strategies](#deduplication)
7. [Spring Boot Implementation](#spring-boot-implementation)
8. [Common Mistakes](#common-mistakes)
9. [Interview Questions](#interview-questions)

---

## Introduction

At-least-once delivery is the most common and practical delivery semantic for production Kafka applications. It guarantees that no message is lost, at the cost of potential duplicates that must be handled by the consumer.

---

## How At-Least-Once Works

```
Producer side:
  acks=all + retries → message WILL reach Kafka (or fail permanently)
  Idempotent producer prevents duplicates AT the Kafka level

Consumer side:
  Process first, then commit offset
  
  Normal flow:
  poll() → process(msg) → commitSync() → SUCCESS
  
  Failure scenario (duplicate):
  poll() → process(msg) → CRASH (before commit)
  restart → poll() → process(msg) AGAIN → commitSync()
  
  The message was processed TWICE, but none were lost.
```

---

## Producer-Side At-Least-Once

```java
@Bean
public ProducerFactory<String, Object> atLeastOnceProducer() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
    config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
    return new DefaultKafkaProducerFactory<>(config);
}
```

---

## Consumer-Side At-Least-Once

```java
@KafkaListener(topics = "orders", groupId = "order-group")
public void processOrder(ConsumerRecord<String, Order> record,
                         Acknowledgment ack) {
    try {
        // Process FIRST
        orderService.process(record.value());
        
        // Then commit (if crash before this, message reprocessed)
        ack.acknowledge();
    } catch (Exception e) {
        // Don't ack → message will be redelivered
        throw e;
    }
}
```

---

## Idempotent Processing Patterns

### Pattern 1: Database Upsert

```java
@Service
public class IdempotentOrderService {
    
    @Autowired
    private JdbcTemplate jdbc;
    
    public void process(Order order) {
        // UPSERT: Insert or update based on unique ID
        jdbc.update("""
            INSERT INTO orders (order_id, customer_id, amount, status)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (order_id)
            DO UPDATE SET status = ?, updated_at = NOW()
            """,
            order.getId(), order.getCustomerId(), 
            order.getAmount(), order.getStatus(),
            order.getStatus());
    }
}
```

### Pattern 2: Deduplication Table

```java
@Service
public class DeduplicationService {
    
    @Autowired
    private JdbcTemplate jdbc;

    @Transactional
    public boolean processIfNotDuplicate(String messageId, Runnable processor) {
        // Check if already processed
        Integer count = jdbc.queryForObject(
            "SELECT COUNT(*) FROM processed_messages WHERE message_id = ?",
            Integer.class, messageId);
        
        if (count != null && count > 0) {
            log.info("Duplicate message {}, skipping", messageId);
            return false;
        }
        
        // Process
        processor.run();
        
        // Mark as processed (in same transaction)
        jdbc.update(
            "INSERT INTO processed_messages (message_id, processed_at) VALUES (?, NOW())",
            messageId);
        
        return true;
    }
}

// Usage
@KafkaListener(topics = "payments")
public void processPayment(ConsumerRecord<String, Payment> record, Acknowledgment ack) {
    String messageId = record.topic() + "-" + record.partition() + "-" + record.offset();
    
    dedupService.processIfNotDuplicate(messageId, () -> {
        paymentService.charge(record.value());
    });
    
    ack.acknowledge();
}
```

### Pattern 3: Redis-Based Deduplication

```java
@Service
public class RedisDeduplication {
    
    @Autowired
    private StringRedisTemplate redis;

    public boolean tryProcess(String messageId, Duration ttl) {
        Boolean isNew = redis.opsForValue()
            .setIfAbsent("processed:" + messageId, "1", ttl);
        return Boolean.TRUE.equals(isNew);
    }
}

@KafkaListener(topics = "notifications")
public void sendNotification(ConsumerRecord<String, Notification> record,
                             Acknowledgment ack) {
    String dedupKey = record.value().getNotificationId();
    
    if (redisDedupe.tryProcess(dedupKey, Duration.ofHours(24))) {
        notificationService.send(record.value());
    } else {
        log.info("Duplicate notification {}, skipping", dedupKey);
    }
    
    ack.acknowledge();
}
```

---

## Deduplication Strategies

```
Deduplication Strategy Comparison:
┌─────────────────┬────────────┬──────────┬───────────────┐
│ Strategy        │ Latency    │ Storage  │ Guarantee     │
│────────────────│───────────│─────────│──────────────│
│ DB Upsert       │ Low        │ Same DB  │ Strong         │
│ Dedup Table     │ Medium     │ DB       │ Strong (ACID)  │
│ Redis Set       │ Very Low   │ Redis    │ Approximate*   │
│ Bloom Filter    │ Very Low   │ Memory   │ Probabilistic  │
│ Idempotent key  │ Low        │ Same DB  │ Strong         │
│ Event version   │ Low        │ Same DB  │ Strong         │
└─────────────────┴────────────┴──────────┴───────────────┘

* Redis may lose data on restart unless persisted
```

---

## Spring Boot Implementation

```java
@Configuration
public class AtLeastOnceConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            atLeastOnceFactory(ConsumerFactory<String, Object> cf) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(6);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        
        // Error handler with DLQ
        factory.setCommonErrorHandler(new DefaultErrorHandler(
            new DeadLetterPublishingRecoverer(kafkaTemplate()),
            new ExponentialBackOff(1000L, 2.0)));
        
        return factory;
    }
}
```

---

## Common Mistakes

### Mistake 1: Not Implementing Idempotency

```java
// BAD: Duplicate processing causes duplicate side effects
@KafkaListener(topics = "payments")
public void chargePayment(Payment payment) {
    paymentGateway.charge(payment); // Charged TWICE on retry!
}

// GOOD: Idempotent processing
@KafkaListener(topics = "payments")
public void chargePayment(Payment payment, Acknowledgment ack) {
    if (!paymentRepository.existsById(payment.getId())) {
        paymentGateway.charge(payment);
        paymentRepository.save(payment);
    }
    ack.acknowledge();
}
```

---

## Interview Questions

### Q1: How do you implement at-least-once delivery in Kafka?

**Answer:**
Producer: `acks=all`, `enable.idempotence=true`, `retries=MAX_VALUE` ensures messages reach Kafka. Consumer: disable auto-commit (`enable.auto.commit=false`), process messages before committing offsets manually. If the consumer crashes after processing but before committing, the message is redelivered on restart. To handle the resulting duplicates, implement idempotent processing using database upserts, deduplication tables, or Redis-based dedup.

### Q2: What are the strategies for handling duplicate messages?

**Answer:**
(1) **Database upsert**: Use `INSERT ON CONFLICT UPDATE` with a natural business key; (2) **Deduplication table**: Record processed message IDs in a table, check before processing; (3) **Redis set**: Fast dedup using `SETNX` with TTL; (4) **Idempotent operations**: Design operations to be naturally idempotent (e.g., "set balance to X" vs "add X to balance"); (5) **Event versioning**: Include version/timestamp in events, only process if newer than current state.

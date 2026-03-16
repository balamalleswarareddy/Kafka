# Kafka Delivery Semantics Overview

## Table of Contents
1. [Introduction](#introduction)
2. [Three Delivery Semantics](#three-delivery-semantics)
3. [At-Most-Once Delivery](#at-most-once)
4. [At-Least-Once Delivery](#at-least-once)
5. [Exactly-Once Semantics](#exactly-once)
6. [Choosing the Right Semantics](#choosing-the-right-semantics)
7. [End-to-End Delivery Guarantees](#end-to-end)
8. [Spring Boot Configuration](#spring-boot-configuration)
9. [Common Mistakes](#common-mistakes)
10. [Interview Questions](#interview-questions)

---

## Introduction

Delivery semantics define how many times a message is guaranteed to be delivered and processed. Understanding these semantics is fundamental to designing reliable event-driven systems.

---

## Three Delivery Semantics

```
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  AT-MOST-ONCE:   0 or 1 delivery                         │
│  Message may be lost, never duplicated                    │
│  ┌──────┐     ┌──────┐     ┌──────┐                     │
│  │Produce│────►│Kafka │────►│Process│                     │
│  │ msg   │     │      │     │0 or 1 │                     │
│  └──────┘     └──────┘     │ times │                     │
│                             └──────┘                     │
│                                                           │
│  AT-LEAST-ONCE: 1 or more deliveries                      │
│  Message never lost, may be duplicated                    │
│  ┌──────┐     ┌──────┐     ┌──────┐                     │
│  │Produce│────►│Kafka │────►│Process│                     │
│  │ msg   │     │      │     │1 or N │                     │
│  └──────┘     └──────┘     │ times │                     │
│                             └──────┘                     │
│                                                           │
│  EXACTLY-ONCE:  Exactly 1 delivery                        │
│  Message never lost, never duplicated                     │
│  ┌──────┐     ┌──────┐     ┌──────┐                     │
│  │Produce│────►│Kafka │────►│Process│                     │
│  │ msg   │     │      │     │exactly│                     │
│  └──────┘     └──────┘     │1 time │                     │
│                             └──────┘                     │
└──────────────────────────────────────────────────────────┘
```

---

## At-Most-Once Delivery

```
How At-Most-Once Works:

Producer side:
  acks=0 (fire and forget)
  OR acks=1 without retries

Consumer side:
  Commit offset BEFORE processing
  
  poll() → commit offset → process message
                              │
                              ✗ Crash here
                              │
                              ▼
                         Message LOST
                         (offset already committed)

When to use:
  - Metrics and monitoring data
  - Log aggregation (where loss is acceptable)
  - High-frequency sensor data (next reading compensates)
  - Cache warming (data will be refreshed)
```

```java
// At-Most-Once Producer
config.put(ProducerConfig.ACKS_CONFIG, "0");
config.put(ProducerConfig.RETRIES_CONFIG, 0);

// At-Most-Once Consumer
config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
config.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 0); // Commit immediately
```

---

## At-Least-Once Delivery

```
How At-Least-Once Works:

Producer side:
  acks=all, retries enabled
  If ACK lost → retry → possible duplicate in Kafka

Consumer side:
  Process message BEFORE committing offset
  
  poll() → process message → commit offset
                │
                ✗ Crash here (after processing, before commit)
                │
                ▼
           Message processed
           Offset NOT committed
           On restart: message processed AGAIN (duplicate)

When to use:
  - Most production applications (with idempotent processing)
  - Order processing, payment processing (with dedup)
  - Any system where duplicates can be detected and handled
```

```java
// At-Least-Once Producer
config.put(ProducerConfig.ACKS_CONFIG, "all");
config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

// At-Least-Once Consumer
config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
// Manual commit after processing
```

---

## Exactly-Once Semantics

```
How Exactly-Once Works:

Kafka-internal EOS (Kafka Streams or read-process-write):
  Transaction {
    1. Read from input topic
    2. Process
    3. Write to output topic
    4. Commit consumer offsets
  }  // All atomic: either ALL succeed or ALL roll back

External EOS (Kafka + Database):
  Database Transaction {
    1. Read from Kafka
    2. Process and save to DB
    3. Save Kafka offset to DB
  }  // Atomic: data and offset committed together

When to use:
  - Financial transactions
  - Inventory management
  - Billing systems
  - Any system where duplicates are unacceptable AND expensive
```

---

## Choosing the Right Semantics

```
Decision Matrix:
┌───────────────────┬─────────────┬─────────────┬─────────────┐
│ Factor            │ At-Most-Once│ At-Least-Once│ Exactly-Once│
│──────────────────│────────────│────────────│────────────│
│ Data loss risk    │ YES          │ NO           │ NO           │
│ Duplicate risk    │ NO           │ YES          │ NO           │
│ Throughput        │ Highest      │ High         │ Moderate     │
│ Latency           │ Lowest       │ Low          │ Higher       │
│ Complexity        │ Simplest     │ Simple       │ Complex      │
│ Resource usage    │ Lowest       │ Low          │ Higher       │
│                   │              │              │              │
│ Use cases:        │              │              │              │
│ Metrics           │ ✓            │              │              │
│ Logs              │ ✓            │              │              │
│ Orders            │              │ ✓            │              │
│ Notifications     │              │ ✓            │              │
│ Payments          │              │              │ ✓            │
│ Inventory         │              │              │ ✓            │
│ Financial ledger  │              │              │ ✓            │
└───────────────────┴─────────────┴─────────────┴─────────────┘
```

---

## End-to-End Delivery Guarantees

```
End-to-End EOS requires ALL components to participate:

┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│ Producer │───►│  Kafka   │───►│ Consumer │───►│ External │
│          │    │  Broker  │    │          │    │ System   │
│Idempotent│    │Replicated│    │Transact. │    │Idempotent│
│acks=all  │    │min.ISR=2 │    │Commit    │    │Dedup key │
└──────────┘    └──────────┘    └──────────┘    └──────────┘
    │                │                │                │
    ▼                ▼                ▼                ▼
 No dupes        No loss         Atomic           No side-
 at write        at store        read+write       effect dupes

If ANY component breaks the chain, EOS is lost!
Most practical approach: At-least-once + idempotent consumers
```

---

## Spring Boot Configuration

```java
// At-Least-Once (Recommended for most applications)
@Configuration
public class AtLeastOnceConfig {
    
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        return new DefaultKafkaProducerFactory<>(config);
    }
    
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return new DefaultKafkaConsumerFactory<>(config);
    }
}

// Exactly-Once (Kafka-to-Kafka)
@Configuration
public class ExactlyOnceConfig {
    
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        DefaultKafkaProducerFactory<String, Object> factory = 
            new DefaultKafkaProducerFactory<>(config);
        factory.setTransactionIdPrefix("tx-");
        return factory;
    }
}
```

---

## Common Mistakes

### Mistake 1: Claiming Exactly-Once Without Full Chain

```
# BAD: "We have exactly-once!"
# Producer: acks=all, idempotent ✓
# Consumer: manual commit ✓
# External DB: No deduplication ✗  ← BROKEN!
# Result: At-least-once with possible DB duplicates

# GOOD: Full chain EOS
# Producer: acks=all, idempotent ✓
# Consumer: manual commit ✓
# External DB: Upsert with idempotency key ✓
```

---

## Interview Questions

### Q1: Explain the three delivery semantics in Kafka.

**Answer:**
**At-most-once**: Messages may be lost but never duplicated. Achieved by committing offsets before processing or using `acks=0`. **At-least-once**: Messages are never lost but may be duplicated. Achieved by processing before committing and retrying on failure. **Exactly-once**: Messages are neither lost nor duplicated. Achieved through Kafka transactions (for Kafka-to-Kafka) or idempotent processing with atomic offset storage (for external systems). Most production systems use at-least-once with idempotent consumers as the practical choice.

### Q2: How would you achieve exactly-once processing with an external database?

**Answer:**
Store the Kafka consumer offset in the same database as the processed data, within the same transaction. On consumer startup, read the stored offset and `seek()` to it. This ensures atomicity: either both the data and offset are committed, or neither is. Combined with an idempotent producer (`enable.idempotence=true`) and `acks=all`, this provides end-to-end exactly-once semantics with the external system.

### Q3: Why is at-least-once with idempotent processing preferred over exactly-once?

**Answer:**
True exactly-once in Kafka requires transactions, which add latency (commit overhead), reduce throughput (transaction barriers), increase complexity (transaction manager, isolation levels), and only work natively for Kafka-to-Kafka pipelines. For external systems, you still need idempotency. At-least-once with idempotent processing achieves the same end result (no duplicates in the target system) with simpler configuration, higher throughput, and broader applicability. The idempotency logic (dedup by ID, upsert) is straightforward for most use cases.

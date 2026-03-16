# Exactly-Once Semantics in Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [What is Exactly-Once?](#what-is-exactly-once)
3. [Kafka's EOS Implementation](#kafka-eos)
4. [Transactional Producer](#transactional-producer)
5. [Read-Committed Consumer](#read-committed-consumer)
6. [Kafka Streams EOS](#kafka-streams-eos)
7. [EOS with External Systems](#eos-external)
8. [Performance Impact](#performance-impact)
9. [Spring Boot EOS Configuration](#spring-boot-eos)
10. [Common Mistakes](#common-mistakes)
11. [Interview Questions](#interview-questions)

---

## Introduction

Exactly-Once Semantics (EOS) was introduced in Kafka 0.11 and ensures that messages are neither lost nor duplicated, even in the presence of failures. It's built on top of idempotent producers and Kafka transactions.

---

## What is Exactly-Once?

```
Exactly-Once = Idempotent Producer + Transactions + Read-Committed Consumer

Components:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  1. Idempotent Producer (per-partition dedup)             │
│     - Producer ID + Sequence Number                       │
│     - Broker detects and rejects duplicates               │
│     - Handles retries without duplication                 │
│                                                           │
│  2. Transactions (atomic multi-partition writes)          │
│     - beginTransaction()                                  │
│     - send() to multiple topics/partitions                │
│     - sendOffsetsToTransaction() (consumer offsets)       │
│     - commitTransaction() or abortTransaction()           │
│                                                           │
│  3. Read-Committed Consumer                               │
│     - isolation.level=read_committed                      │
│     - Only sees committed (non-aborted) messages          │
│     - Ignores messages from aborted transactions          │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Kafka's EOS Implementation

```
Transactional Write Flow:

Producer                     Transaction           Broker
(transactional.id="tx-1")   Coordinator
    │                            │                    │
    │── InitProducerId ─────────►│                    │
    │◄─ PID=42, Epoch=1 ────────│                    │
    │                            │                    │
    │── BeginTransaction ───────►│                    │
    │                            │                    │
    │── AddPartitionsToTx ──────►│                    │
    │   (orders-P0, orders-P1)   │                    │
    │                            │                    │
    │── Produce(orders-P0) ─────────────────────────►│
    │── Produce(orders-P1) ─────────────────────────►│
    │                            │                    │
    │── AddOffsetsToTx ─────────►│                    │
    │   (consumer group offsets) │                    │
    │                            │                    │
    │── TxnOffsetCommit ────────────────────────────►│
    │   (consumer offsets)       │                    │
    │                            │                    │
    │── EndTransaction(COMMIT)──►│                    │
    │                            │── WriteTxnMarker──►│
    │                            │   (COMMIT marker)  │
    │◄─ Success ─────────────────│                    │
    │                            │                    │

All writes are atomic: either ALL committed or ALL aborted
Consumer with read_committed only sees after COMMIT marker
```

---

## Transactional Producer

```java
@Configuration
public class TransactionalProducerConfig {
    
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        
        DefaultKafkaProducerFactory<String, Object> factory =
            new DefaultKafkaProducerFactory<>(config);
        
        // Enable transactions
        factory.setTransactionIdPrefix("order-service-tx-");
        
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
    
    // Declarative transaction
    @Transactional("kafkaTransactionManager")
    public void processOrder(Order order) {
        // Both sends in same transaction
        kafkaTemplate.send("orders", order.getId(), order);
        kafkaTemplate.send("order-events", order.getId(), 
            new OrderEvent("CREATED", order));
        // If either fails: both aborted
        // If success: both committed atomically
    }
    
    // Programmatic transaction
    public void processOrderProgrammatic(Order order) {
        kafkaTemplate.executeInTransaction(ops -> {
            ops.send("orders", order.getId(), order);
            ops.send("notifications", order.getCustomerId(), 
                new Notification(order));
            return null;
        });
    }
}
```

---

## Read-Committed Consumer

```java
@Bean
public ConsumerFactory<String, Object> readCommittedConsumer() {
    Map<String, Object> config = new HashMap<>();
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    
    // Read-committed: only see committed transactional messages
    config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    
    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    return new DefaultKafkaConsumerFactory<>(config);
}

// What read_committed means:
// 
// Partition log:
// [msg1-committed] [msg2-tx-open] [msg3-committed] [msg4-tx-open]
//
// read_uncommitted (default): reads msg1, msg2, msg3, msg4
// read_committed:             reads msg1, msg3 (skips open/aborted)
//                             msg2 visible only after its tx commits
//
// LSO (Last Stable Offset): offset of first open transaction
// Consumer can only read up to LSO
```

---

## Kafka Streams EOS

```java
// Kafka Streams provides built-in EOS
Properties props = new Properties();
props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, 
    StreamsConfig.EXACTLY_ONCE_V2);  // EOS v2 (Kafka 2.5+)

// What this does:
// 1. Uses transactional producers internally
// 2. Commits consumer offsets within transactions
// 3. Read-committed isolation for changelog topics
// 4. Atomic state store updates
//
// The read-process-write cycle is fully atomic:
//   Read from input topic
//   Process (update state stores)
//   Write to output topic
//   Commit input offsets
// All in one transaction
```

---

## EOS with External Systems

```
Kafka EOS only covers Kafka-to-Kafka.
For external systems, use the "log offset in DB" pattern:

@Transactional  // Database transaction
public void processExactlyOnce(ConsumerRecord<String, Order> record) {
    String offsetKey = record.topic() + "-" + record.partition();
    
    // Check if already processed
    Long lastOffset = offsetRepository.getLastOffset(offsetKey);
    if (lastOffset != null && record.offset() <= lastOffset) {
        return; // Already processed
    }
    
    // Process order
    orderRepository.save(record.value());
    
    // Save offset in SAME DB transaction
    offsetRepository.saveOffset(offsetKey, record.offset());
    
    // Both succeed or both fail → exactly-once with DB
}
```

---

## Performance Impact

```
EOS Performance Overhead:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│ Idempotent Producer (no transactions):                    │
│   Overhead: ~1-3% throughput reduction                    │
│   Reason: Sequence number tracking per partition          │
│   ALWAYS enable this (virtually free)                     │
│                                                           │
│ Transactional Producer:                                   │
│   Overhead: ~10-20% throughput reduction                  │
│   Reason:                                                 │
│   - InitProducerId RPC on startup                         │
│   - AddPartitionsToTx RPC per new partition               │
│   - EndTransaction RPC (commit/abort)                     │
│   - Transaction coordinator overhead                      │
│   - Latency: adds ~10-30ms for commit                     │
│                                                           │
│ Read-Committed Consumer:                                  │
│   Overhead: Variable                                      │
│   Reason: Can't read past open transactions (LSO)         │
│   If transactions are long: consumer may stall            │
│   If transactions are short: minimal impact               │
│                                                           │
│ Recommendation:                                           │
│   For most apps: at-least-once + idempotent consumer      │
│   For Kafka-to-Kafka: EOS v2 with Kafka Streams           │
│   For critical finance: Full transactional producer       │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Spring Boot EOS Configuration

```yaml
# application.yml for EOS
spring:
  kafka:
    producer:
      acks: all
      properties:
        enable.idempotence: true
      transaction-id-prefix: order-service-tx-
    consumer:
      isolation-level: read_committed
      enable-auto-commit: false
      properties:
        auto.offset.reset: earliest
```

---

## Common Mistakes

### Mistake 1: Long-Running Transactions

```java
// BAD: Transaction spans slow external call
kafkaTemplate.executeInTransaction(ops -> {
    ops.send("orders", order);
    externalService.call(order);  // 10 seconds!
    ops.send("confirmations", confirmation);
    return null;
});
// Transaction holds resources for 10+ seconds
// Blocks consumers reading with read_committed

// GOOD: Keep transactions short
kafkaTemplate.executeInTransaction(ops -> {
    ops.send("orders", order);
    ops.send("process-requests", processRequest);
    return null;
});
// External call happens in a separate consumer
```

---

## Interview Questions

### Q1: How does Kafka implement exactly-once semantics?

**Answer:**
Through three mechanisms: (1) **Idempotent producer**: Uses Producer ID + sequence numbers per partition to detect and reject duplicate writes from retries; (2) **Transactions**: `beginTransaction()`, `send()`, `sendOffsetsToTransaction()`, `commitTransaction()` makes multi-partition writes atomic — all succeed or all abort; (3) **Read-committed consumer**: `isolation.level=read_committed` ensures consumers only see messages from committed transactions, never from aborted ones. Together, these provide exactly-once for read-process-write patterns within Kafka.

### Q2: What is the performance cost of exactly-once semantics?

**Answer:**
Idempotent producer adds ~1-3% overhead (negligible, always recommended). Transactions add ~10-20% throughput reduction due to coordinator RPCs (init, add partitions, commit), with ~10-30ms additional latency per transaction commit. Read-committed consumers may experience stalls if open transactions block the Last Stable Offset. The overhead is acceptable for critical data but unnecessary for most applications where at-least-once with idempotent consumers achieves the same practical result with better performance.

### Q3: Can you achieve exactly-once from Kafka to an external database?

**Answer:**
Not with Kafka transactions alone (they only cover Kafka-to-Kafka). For external systems, use the **"offset in database"** pattern: store the Kafka offset in the same database transaction as the processed data. On restart, `seek()` to the stored offset. This provides effectively exactly-once because either both the data and offset commit (success) or neither does (rollback). Alternative: use the Outbox pattern with CDC for the reverse direction (database-to-Kafka).

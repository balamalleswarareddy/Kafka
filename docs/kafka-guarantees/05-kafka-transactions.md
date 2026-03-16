# Kafka Transactions - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [Transaction Architecture](#transaction-architecture)
3. [Transaction Coordinator](#transaction-coordinator)
4. [Transaction Protocol](#transaction-protocol)
5. [Transaction Configuration](#configuration)
6. [Read-Process-Write Pattern](#read-process-write)
7. [Spring Boot Transactions](#spring-boot-transactions)
8. [Transaction + Database](#transaction-database)
9. [Performance Considerations](#performance)
10. [Common Mistakes](#common-mistakes)
11. [Interview Questions](#interview-questions)

---

## Introduction

Kafka transactions enable atomic writes across multiple topics and partitions, combined with consumer offset commits. They are the foundation of exactly-once semantics for read-process-write patterns.

---

## Transaction Architecture

```
Transaction Components:

┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Transaction Coordinator (broker):                        │
│  - Manages transaction state                              │
│  - Stores state in __transaction_state topic              │
│  - Writes COMMIT/ABORT markers to data partitions         │
│                                                           │
│  Transactional Producer:                                  │
│  - Has transactional.id (persistent across restarts)      │
│  - Gets PID + Epoch from coordinator                      │
│  - Sends begin/commit/abort to coordinator                │
│                                                           │
│  __transaction_state topic:                               │
│  - 50 partitions (transaction.state.log.num.partitions)   │
│  - Stores: transactional.id → {PID, Epoch, State, Parts} │
│  - Compacted topic                                        │
│                                                           │
│  Control Messages (in data partitions):                   │
│  - COMMIT marker: signals transaction committed           │
│  - ABORT marker: signals transaction aborted              │
│  - read_committed consumers use these to filter           │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Transaction Protocol

```
Full Transaction Lifecycle:

Producer                    Coordinator              Data Broker
   │                            │                        │
   │── FindCoordinator ────────►│                        │
   │◄─ Coordinator=Broker2 ─────│                        │
   │                            │                        │
   │── InitProducerId ─────────►│                        │
   │   transactional.id="tx-1"  │                        │
   │◄─ PID=42, Epoch=1 ────────│                        │
   │                            │                        │
   │── BeginTransaction ───────►│  (local only)          │
   │                            │                        │
   │── AddPartitionsToTx ──────►│                        │
   │   [orders-P0, orders-P1]   │                        │
   │                            │                        │
   │── Produce(orders-P0) ──────────────────────────────►│
   │── Produce(orders-P1) ──────────────────────────────►│
   │                            │                        │
   │── AddOffsetsToTxn ────────►│                        │
   │   group="my-consumer"      │                        │
   │                            │                        │
   │── TxnOffsetCommit ────────────────────────────────►│
   │                            │                        │
   │── EndTransaction(COMMIT) ─►│                        │
   │                            │── WriteTxnMarkers ────►│
   │                            │   COMMIT to orders-P0  │
   │                            │   COMMIT to orders-P1  │
   │                            │   COMMIT to __consumer_│
   │                            │         _offsets       │
   │◄─ Success ─────────────────│                        │
```

---

## Transaction Configuration

```properties
# Producer
transactional.id=order-service-tx-1
enable.idempotence=true
acks=all

# Broker
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
transaction.max.timeout.ms=900000  # 15 min max

# Consumer
isolation.level=read_committed
enable.auto.commit=false
```

---

## Read-Process-Write Pattern

```java
// The core EOS pattern: read from input, process, write to output
public class ReadProcessWrite {
    
    private final KafkaConsumer<String, Order> consumer;
    private final KafkaProducer<String, OrderResult> producer;
    
    public void run() {
        consumer.subscribe(List.of("input-orders"));
        
        while (true) {
            ConsumerRecords<String, Order> records = 
                consumer.poll(Duration.ofMillis(100));
            
            if (records.isEmpty()) continue;
            
            producer.beginTransaction();
            try {
                for (ConsumerRecord<String, Order> record : records) {
                    // Process
                    OrderResult result = processOrder(record.value());
                    
                    // Write to output
                    producer.send(new ProducerRecord<>(
                        "output-results", record.key(), result));
                }
                
                // Commit consumer offsets within transaction
                producer.sendOffsetsToTransaction(
                    getOffsetsToCommit(records),
                    consumer.groupMetadata());
                
                // Atomic commit: output messages + input offsets
                producer.commitTransaction();
                
            } catch (Exception e) {
                producer.abortTransaction();
                // Consumer will re-read from last committed offset
            }
        }
    }
}
```

---

## Spring Boot Transactions

```java
@Configuration
public class KafkaTransactionConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        
        DefaultKafkaProducerFactory<String, Object> factory =
            new DefaultKafkaProducerFactory<>(config);
        factory.setTransactionIdPrefix("order-tx-");
        return factory;
    }

    @Bean
    public KafkaTransactionManager<String, Object> kafkaTransactionManager(
            ProducerFactory<String, Object> pf) {
        return new KafkaTransactionManager<>(pf);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            transactionalFactory(ConsumerFactory<String, Object> cf,
                               KafkaTransactionManager<String, Object> txManager) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        factory.getContainerProperties()
            .setTransactionManager(txManager);
        return factory;
    }
}

@Service
public class TransactionalService {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    // Declarative transaction
    @Transactional("kafkaTransactionManager")
    public void atomicSend(Order order) {
        kafkaTemplate.send("orders", order.getId(), order);
        kafkaTemplate.send("audit", order.getId(), 
            new AuditEvent("ORDER_CREATED", order));
    }

    // Programmatic transaction
    public void atomicSendProgrammatic(Order order) {
        kafkaTemplate.executeInTransaction(ops -> {
            ops.send("orders", order.getId(), order);
            ops.send("audit", order.getId(), 
                new AuditEvent("ORDER_CREATED", order));
            return null;
        });
    }

    // Consumer that produces transactionally
    @KafkaListener(topics = "input-orders", 
                   containerFactory = "transactionalFactory")
    @Transactional("kafkaTransactionManager")
    public void processAndForward(Order order) {
        OrderResult result = processOrder(order);
        kafkaTemplate.send("output-results", order.getId(), result);
        // Consumer offset + output message committed atomically
    }
}
```

---

## Transaction + Database

```java
// ChainedTransactionManager for Kafka + Database atomic operations
@Configuration
public class ChainedTransactionConfig {

    @Bean
    public PlatformTransactionManager chainedTransactionManager(
            KafkaTransactionManager<String, Object> kafkaTx,
            DataSourceTransactionManager dbTx) {
        // WARNING: This is NOT true 2PC (two-phase commit)
        // It's "best effort" - commits in order, last to commit can fail
        return new ChainedTransactionManager(kafkaTx, dbTx);
    }
}

// Better approach: Outbox Pattern
@Service
public class OutboxService {
    
    @Autowired
    private OrderRepository orderRepository;
    
    @Autowired
    private OutboxRepository outboxRepository;
    
    @Transactional  // Database transaction
    public void createOrder(Order order) {
        // Save to DB
        orderRepository.save(order);
        
        // Save to outbox table (same DB transaction)
        outboxRepository.save(new OutboxEvent(
            "orders", order.getId(), toJson(order)));
        
        // Separate process reads outbox and publishes to Kafka
    }
}
```

---

## Performance Considerations

```
Transaction Overhead:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│ Per-transaction cost:                                     │
│   InitProducerId:     ~5ms (once per producer session)    │
│   AddPartitionsToTx:  ~2ms (per new partition in tx)      │
│   EndTransaction:     ~5-10ms (commit to coordinator)     │
│   WriteTxnMarkers:    ~5ms (markers to data partitions)   │
│                                                           │
│ Total overhead per transaction: ~15-30ms                  │
│                                                           │
│ Optimization: Batch multiple messages per transaction     │
│   1 msg per tx:  30ms overhead per msg (bad)              │
│   100 msgs per tx: 0.3ms overhead per msg (good)          │
│   1000 msgs per tx: 0.03ms overhead per msg (excellent)   │
│                                                           │
│ Best practice: Commit transaction per poll() batch        │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Common Mistakes

### Mistake 1: One Transaction Per Message

```java
// BAD: Transaction per message (huge overhead)
for (Order order : orders) {
    kafkaTemplate.executeInTransaction(ops -> {
        ops.send("orders", order.getId(), order);
        return null;
    });
}

// GOOD: Batch messages in one transaction
kafkaTemplate.executeInTransaction(ops -> {
    for (Order order : orders) {
        ops.send("orders", order.getId(), order);
    }
    return null;
});
```

---

## Interview Questions

### Q1: How do Kafka transactions work?

**Answer:**
A transaction coordinator (broker) manages the transaction lifecycle. The producer sends `InitProducerId` to get a PID+Epoch, then `BeginTransaction`, followed by `Produce` requests and `AddPartitionsToTx` for each new partition. For consumer offset commits, `AddOffsetsToTxn` and `TxnOffsetCommit` are sent. Finally, `EndTransaction(COMMIT)` tells the coordinator to write COMMIT markers to all involved partitions. Read-committed consumers only see messages after the COMMIT marker, ignoring aborted transactions.

### Q2: What is the Outbox pattern and why is it preferred over ChainedTransactionManager?

**Answer:**
The Outbox pattern stores events in an outbox table within the same database transaction as the business data. A separate process (polling or CDC) reads the outbox and publishes to Kafka. This ensures atomicity because both the data and the event are in the same database transaction. `ChainedTransactionManager` attempts to commit multiple transaction managers in sequence, but if the last one fails after the first committed, consistency is broken. The Outbox pattern avoids distributed transactions entirely.

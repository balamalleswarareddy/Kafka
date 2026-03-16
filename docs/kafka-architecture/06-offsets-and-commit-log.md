# Kafka Offsets and Commit Log - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [The Commit Log Concept](#the-commit-log-concept)
3. [Understanding Offsets](#understanding-offsets)
4. [Offset Commit Strategies](#offset-commit-strategies)
5. [Auto Commit vs Manual Commit](#auto-commit-vs-manual-commit)
6. [Commit Modes in Detail](#commit-modes-in-detail)
7. [Offset Reset Policies](#offset-reset-policies)
8. [Offset Storage and __consumer_offsets](#offset-storage)
9. [Offset Management in Spring Boot](#offset-management-in-spring-boot)
10. [Time-Based Offset Lookup](#time-based-offset-lookup)
11. [Offset Monitoring and Lag](#offset-monitoring-and-lag)
12. [Common Mistakes](#common-mistakes)
13. [Performance Considerations](#performance-considerations)
14. [Interview Questions](#interview-questions)

---

## Introduction

Kafka's commit log is the foundational data structure that enables its durability, ordering, and replay capabilities. Offsets are the mechanism by which consumers track their position in the log. Understanding these concepts is critical for building reliable event-driven applications.

### Learning Objectives
- Understand the commit log structure and its advantages
- Master offset management strategies
- Implement correct commit strategies for your use case
- Monitor consumer lag effectively
- Avoid common offset-related pitfalls

---

## The Commit Log Concept

### What is a Commit Log?

```
Kafka Partition = Append-Only Commit Log

┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
│ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │10 │11 │ ──► New messages
└───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘     appended here
  ▲                               ▲                ▲
  │                               │                │
  Oldest message              Consumer's          Latest
  (may be deleted              current             message
  by retention)                position             (LEO)

Properties:
- Append-only: New messages always added at the end
- Immutable: Messages cannot be modified once written
- Ordered: Messages have strict ordering within a partition
- Durable: Written to disk, replicated across brokers
- Indexed: Each message has a unique offset (sequential integer)
```

### Why Append-Only?

```
Traditional Database vs Commit Log:

Database (Random I/O):
  ┌─────────────────────────────┐
  │ UPDATE row WHERE id=5       │  ← Random seek to find row
  │ INSERT INTO table VALUES... │  ← Find free space
  │ DELETE FROM table WHERE...  │  ← Mark and compact
  └─────────────────────────────┘
  Disk: Random seeks, slow on HDD

Commit Log (Sequential I/O):
  ┌─────────────────────────────┐
  │ APPEND message to end       │  ← Always sequential write
  │ APPEND message to end       │  ← Always sequential write
  │ APPEND message to end       │  ← Always sequential write
  └─────────────────────────────┘
  Disk: Sequential writes, fast even on HDD
  
  Sequential writes on disk: ~600 MB/s
  Random writes on disk:     ~100 KB/s (6000x slower!)
```

### Log Segment Files

```
Partition Directory: /data/kafka/orders-0/

Log Segments (named by base offset):
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  00000000000000000000.log      (offsets 0 - 53,291,199)  │
│  00000000000000000000.index                               │
│  00000000000000000000.timeindex                           │
│                                                           │
│  00000000000053291200.log      (offsets 53,291,200 - ...) │
│  00000000000053291200.index    ← ACTIVE segment           │
│  00000000000053291200.timeindex                           │
│                                                           │
│  Segment rolls when:                                      │
│  - Size > log.segment.bytes (1 GB default)                │
│  - Age > log.roll.ms (7 days default)                     │
│                                                           │
│  Old segments deleted when:                               │
│  - Age > log.retention.hours (7 days default)             │
│  - Total size > log.retention.bytes (-1 = unlimited)      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Understanding Offsets

### What is an Offset?

```
Offset: A unique, sequential, immutable identifier for each message in a partition

Key Properties:
┌──────────────────────────────────────────────────────┐
│ 1. Per-partition: Offsets are unique WITHIN a partition│
│    Topic-A P0: [0, 1, 2, 3, ...]                     │
│    Topic-A P1: [0, 1, 2, 3, ...]  (separate sequence)│
│                                                       │
│ 2. Sequential: Always increases by 1                  │
│    (except with compacted topics)                     │
│                                                       │
│ 3. Immutable: Once assigned, never changes            │
│                                                       │
│ 4. 64-bit long: Can handle massive message counts     │
│    Max: 9,223,372,036,854,775,807 messages            │
│                                                       │
│ 5. NOT global: Offset 5 in P0 and P1 are different    │
│    messages                                           │
└──────────────────────────────────────────────────────┘
```

### Important Offset Positions

```
Partition View:
┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
│ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │
└───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘
  ▲           ▲               ▲           ▲
  │           │               │           │
  Log Start   Committed       Current     LEO
  Offset      Offset          Position    (next write)
  (earliest)  (last committed)(fetching)

- Log Start Offset: Earliest available message (older ones deleted)
- Committed Offset: Last offset the consumer confirmed processing
- Current Position: Where consumer is currently reading
- LEO (Log End Offset): Next offset to be written
- High Watermark: Last offset replicated to all ISR (consumer-visible limit)
```

---

## Offset Commit Strategies

### The Importance of Offset Commits

```
Why Offset Commits Matter:

Scenario: Consumer reads messages 5, 6, 7, 8, 9
  
  If committed offset = 7, then consumer crashes:
  ┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
  │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │
  └───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘
                              ▲       ▲
                              │       │
                        Last committed  These 2 messages
                                        will be reprocessed!
  
  After restart: Consumer starts from offset 8
  Messages 8, 9 are processed AGAIN (at-least-once)
  
  If committed offset = 10 (before processing 8, 9):
  Messages 8, 9 might be LOST (at-most-once)
```

### Three Delivery Semantics

```
┌─────────────────────────────────────────────────────────┐
│                                                          │
│  At-Most-Once:                                           │
│  Commit BEFORE processing                                │
│  Risk: Message lost if crash after commit but before     │
│  processing                                              │
│  ┌─────────┐  ┌──────────────┐  ┌─────────────┐        │
│  │ Read    │─►│ Commit Offset│─►│ Process     │        │
│  │ Message │  │              │  │ Message     │        │
│  └─────────┘  └──────────────┘  └─────────────┘        │
│                                                          │
│  At-Least-Once (most common):                            │
│  Commit AFTER processing                                 │
│  Risk: Message processed twice if crash after process    │
│  but before commit                                       │
│  ┌─────────┐  ┌─────────────┐  ┌──────────────┐        │
│  │ Read    │─►│ Process     │─►│ Commit Offset│        │
│  │ Message │  │ Message     │  │              │        │
│  └─────────┘  └─────────────┘  └──────────────┘        │
│                                                          │
│  Exactly-Once:                                           │
│  Transactional processing + commit                       │
│  No data loss, no duplicates                             │
│  ┌───────────────────────────────────┐                   │
│  │ Transaction {                     │                   │
│  │   Read → Process → Commit → Send  │                   │
│  │ }                                 │                   │
│  └───────────────────────────────────┘                   │
│                                                          │
└─────────────────────────────────────────────────────────┘
```

---

## Auto Commit vs Manual Commit

### Auto Commit

```java
// Auto commit configuration
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);      // Default
props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000); // Every 5 seconds

// How it works:
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);  // What if this is slow?
    }
    // Auto-commit happens during next poll() call
    // if 5 seconds have passed since last commit
}
```

```
Auto Commit Timeline:
t=0s:    poll() returns 100 records, commits previous offsets
t=1s:    Processing records...
t=2s:    Still processing...
t=3s:    Still processing...
t=4s:    Processing complete
t=5s:    poll() returns next batch, auto-commits offset 100
         *** If crash at t=3s: records 0-99 uncommitted ***
         *** Will be reprocessed after restart            ***
```

### Manual Commit

```java
// Manual commit - synchronous
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
    consumer.commitSync();  // Blocks until commit succeeds
}
```

```java
// Manual commit - asynchronous (non-blocking, best effort)
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
    consumer.commitAsync((offsets, exception) -> {
        if (exception != null) {
            log.error("Commit failed for offsets: {}", offsets, exception);
        }
    });
}
```

```java
// Per-partition commit (finest granularity)
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    for (TopicPartition partition : records.partitions()) {
        List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
        
        for (ConsumerRecord<String, String> record : partitionRecords) {
            process(record);
        }
        
        // Commit for this partition only
        long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
        consumer.commitSync(Map.of(
            partition, new OffsetAndMetadata(lastOffset + 1)  // +1 = next offset to read
        ));
    }
}
```

---

## Commit Modes in Detail

### Comparison

```
┌──────────────┬────────────┬────────────┬─────────────────┐
│ Mode         │ Durability │ Performance│ Use Case         │
│─────────────│───────────│───────────│────────────────│
│ Auto Commit  │ Weak       │ Best       │ Non-critical data│
│ Sync Commit  │ Strong     │ Slowest    │ Critical data    │
│ Async Commit │ Medium     │ Good       │ High throughput  │
│ Per-Record   │ Strongest  │ Worst      │ Financial txns   │
│ Per-Batch    │ Strong     │ Good       │ Best balance     │
│ Per-Partition│ Strong     │ Good       │ Ordered processing│
└──────────────┴────────────┴────────────┴─────────────────┘
```

---

## Offset Reset Policies

### auto.offset.reset

```
What happens when a consumer has NO committed offset?
(New consumer group, or offsets expired)

┌───────────────────────────────────────────────────────┐
│                                                        │
│  auto.offset.reset = "earliest"                        │
│  ┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐           │
│  │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │           │
│  └───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘           │
│  ▲                                                     │
│  Start from the beginning (read ALL available messages)│
│                                                        │
│  auto.offset.reset = "latest" (DEFAULT)                │
│  ┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐           │
│  │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │           │
│  └───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘           │
│                                              ▲         │
│  Start from the end (only NEW messages)                │
│                                                        │
│  auto.offset.reset = "none"                            │
│  Throws exception if no committed offset exists        │
│  Use when you want explicit control                    │
│                                                        │
└───────────────────────────────────────────────────────┘
```

### When Reset Happens

```
Offset reset triggers:
1. New consumer group (no committed offsets exist)
2. Committed offset is out of range
   (offset expired due to retention policy)
3. Explicit seek to beginning/end
```

---

## Offset Storage

### __consumer_offsets Internal Topic

```
┌──────────────────────────────────────────────────────┐
│           __consumer_offsets Topic                     │
│                                                       │
│  Partitions: 50 (offsets.topic.num.partitions)        │
│  Replication: 3 (offsets.topic.replication.factor)    │
│  Cleanup: compact                                     │
│  Retention: offsets.retention.minutes (7 days)        │
│                                                       │
│  Record Format:                                       │
│  Key:   [group_id, topic, partition]                  │
│  Value: [offset, leader_epoch, metadata, timestamp]   │
│                                                       │
│  Partition assignment:                                 │
│  target_partition = hash(group_id) % 50               │
│                                                       │
│  Examples:                                            │
│  Key: [order-group, orders, 0]                        │
│  Value: {offset: 15234, epoch: 3, ts: 1706000000}    │
│                                                       │
│  Key: [order-group, orders, 1]                        │
│  Value: {offset: 8921, epoch: 3, ts: 1706000000}     │
└──────────────────────────────────────────────────────┘
```

---

## Offset Management in Spring Boot

### AckMode Options

```java
@Configuration
public class OffsetConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            kafkaListenerContainerFactory(ConsumerFactory<String, Object> cf) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        
        // Choose AckMode:
        // RECORD: Commit after each record processed
        // BATCH: Commit after all records in poll() batch (DEFAULT)
        // TIME: Commit after ackTime milliseconds
        // COUNT: Commit after ackCount records
        // COUNT_TIME: Commit after count OR time
        // MANUAL: Listener calls Acknowledgment.acknowledge()
        // MANUAL_IMMEDIATE: Like MANUAL but commits immediately
        
        factory.getContainerProperties().setAckMode(
            ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        
        return factory;
    }
}
```

### Practical Examples

```java
@Component
public class OffsetManagementExamples {

    // BATCH mode (default) - commit after processing all records in poll batch
    @KafkaListener(topics = "orders", groupId = "batch-group")
    public void batchCommit(List<ConsumerRecord<String, Order>> records) {
        for (ConsumerRecord<String, Order> record : records) {
            processOrder(record.value());
        }
        // Offset committed automatically after this method returns
    }

    // MANUAL mode - commit when you decide
    @KafkaListener(topics = "payments", groupId = "manual-group",
                   containerFactory = "manualAckFactory")
    public void manualCommit(ConsumerRecord<String, Payment> record,
                             Acknowledgment ack) {
        try {
            processPayment(record.value());
            ack.acknowledge();  // Commit this offset
        } catch (RetryableException e) {
            ack.nack(Duration.ofSeconds(5));  // Retry after 5 seconds
        }
    }
    
    // Seek to specific offset (replay)
    @KafkaListener(topics = "events", groupId = "replay-group")
    public void consumeWithSeek(ConsumerRecord<String, String> record,
                                Consumer<?, ?> consumer) {
        // Seek to beginning of partition (replay all)
        consumer.seekToBeginning(
            consumer.assignment()
        );
    }
}
```

### Programmatic Offset Management

```java
@Service
public class OffsetManagementService {

    @Autowired
    private KafkaAdmin kafkaAdmin;

    // Get current committed offsets for a consumer group
    public Map<TopicPartition, Long> getCommittedOffsets(String groupId) {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            ListConsumerGroupOffsetsResult result = 
                admin.listConsumerGroupOffsets(groupId);
            
            Map<TopicPartition, OffsetAndMetadata> offsets = 
                result.partitionsToOffsetAndMetadata().get();
            
            return offsets.entrySet().stream()
                .collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> e.getValue().offset()
                ));
        }
    }

    // Reset offsets to earliest (replay all messages)
    public void resetToEarliest(String groupId, String topic) {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            // First, get all partitions
            TopicDescription desc = admin.describeTopics(List.of(topic))
                .topicNameValues().get(topic).get();
            
            // Get earliest offsets
            Map<TopicPartition, OffsetSpec> request = desc.partitions().stream()
                .collect(Collectors.toMap(
                    p -> new TopicPartition(topic, p.partition()),
                    p -> OffsetSpec.earliest()
                ));
            
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest =
                admin.listOffsets(request).all().get();
            
            // Set offsets
            Map<TopicPartition, OffsetAndMetadata> newOffsets = earliest.entrySet().stream()
                .collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> new OffsetAndMetadata(e.getValue().offset())
                ));
            
            admin.alterConsumerGroupOffsets(groupId, newOffsets).all().get();
        }
    }
}
```

---

## Time-Based Offset Lookup

```java
// Find offsets for a specific timestamp
public Map<TopicPartition, Long> getOffsetsForTimestamp(String topic, long timestamp) {
    try (Consumer<String, String> consumer = createConsumer()) {
        List<PartitionInfo> partitions = consumer.partitionsFor(topic);
        
        Map<TopicPartition, Long> timestampMap = partitions.stream()
            .collect(Collectors.toMap(
                p -> new TopicPartition(topic, p.partition()),
                p -> timestamp
            ));
        
        Map<TopicPartition, OffsetAndTimestamp> result = 
            consumer.offsetsForTimes(timestampMap);
        
        return result.entrySet().stream()
            .filter(e -> e.getValue() != null)
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                e -> e.getValue().offset()
            ));
    }
}

// Use case: Reprocess all events from last hour
long oneHourAgo = Instant.now().minus(1, ChronoUnit.HOURS).toEpochMilli();
Map<TopicPartition, Long> offsets = getOffsetsForTimestamp("orders", oneHourAgo);
// Then use AdminClient.alterConsumerGroupOffsets() or consumer.seek()
```

---

## Offset Monitoring and Lag

### Consumer Lag

```
Consumer Lag = Latest Offset - Committed Offset

Topic: orders, Partition 0:
  Log End Offset (latest):     15,000
  Consumer committed offset:   12,500
  Consumer Lag:                 2,500 messages

┌───────────────────────────────────────────────────────┐
│  0 ......... 12,500 ........... 15,000                │
│  ▲           ▲                  ▲                     │
│  │           │                  │                     │
│  Start       Committed          LEO                   │
│                                                       │
│              │◄── Lag: 2,500 ──►│                     │
│                                                       │
│  Action needed if lag is:                             │
│  - Growing: Consumer is slower than producer          │
│  - Stable: Consumer keeping up (with constant delay)  │
│  - Shrinking: Consumer catching up                    │
└───────────────────────────────────────────────────────┘
```

### Monitoring with Spring Boot Actuator

```java
@Component
public class ConsumerLagMonitor {

    @Autowired
    private MeterRegistry meterRegistry;

    @KafkaListener(topics = "orders", groupId = "order-group")
    public void consume(ConsumerRecord<String, Order> record,
                        Consumer<?, ?> consumer) {
        // Process message
        processOrder(record.value());
        
        // Calculate and report lag
        long endOffset = consumer.endOffsets(
            Set.of(new TopicPartition(record.topic(), record.partition()))
        ).values().iterator().next();
        
        long lag = endOffset - record.offset();
        
        meterRegistry.gauge("kafka.consumer.lag",
            Tags.of("topic", record.topic(),
                     "partition", String.valueOf(record.partition()),
                     "group", "order-group"),
            lag);
    }
}
```

---

## Common Mistakes

### Mistake 1: Not Understanding Committed Offset Semantics

```java
// The committed offset is the NEXT offset to be read, not the last read
// BAD: Committing the offset of the last record
consumer.commitSync(Map.of(
    partition, new OffsetAndMetadata(lastRecord.offset())  // WRONG!
));

// GOOD: Commit offset + 1
consumer.commitSync(Map.of(
    partition, new OffsetAndMetadata(lastRecord.offset() + 1)  // CORRECT!
));
```

### Mistake 2: Auto Commit with Slow Processing

```java
// BAD: Auto commit with slow processing can lose messages
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000);

// If processing takes 10 seconds per batch:
// poll() → auto-commits previous batch → process current batch
// If crash during processing: current batch is already committed → LOST

// GOOD: Manual commit for reliable processing
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
```

### Mistake 3: Forgetting Offset Expiry

```
# Offsets expire after offsets.retention.minutes (default: 7 days)
# If your consumer group is inactive for > 7 days:
# - All committed offsets are DELETED
# - Consumer restarts with auto.offset.reset policy
# - Could re-read millions of messages (earliest) or miss all (latest)

Solution: Monitor inactive consumer groups and reset before expiry
```

### Mistake 4: Not Handling Rebalance During Commit

```java
// BAD: Commit may fail during rebalance
try {
    consumer.commitSync();
} catch (CommitFailedException e) {
    // Swallowing this can cause duplicate processing
}

// GOOD: Handle properly with ConsumerRebalanceListener
consumer.subscribe(topics, new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        // Commit current offsets before partitions are taken away
        consumer.commitSync(currentOffsets);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // Optionally seek to specific offsets
    }
});
```

---

## Performance Considerations

### Commit Frequency Trade-offs

```
┌───────────────────────────────────────────────────────┐
│ Commit Frequency     │ Throughput │ Duplicate Risk     │
│─────────────────────│──────────│───────────────────│
│ Every record         │ LOW       │ MINIMAL             │
│ Every N records      │ MEDIUM    │ Up to N duplicates  │
│ Every poll() batch   │ HIGH      │ Up to batch size    │
│ Time-based (5s)      │ HIGHEST   │ Up to 5s of data    │
└───────────────────────────────────────────────────────┘

Recommendation:
- For most cases: BATCH mode (commit per poll batch)
- For critical data: MANUAL mode with per-record commit
- For high throughput: MANUAL with periodic batch commits
```

---

## Interview Questions

### Q1: What is the difference between an offset and a committed offset?

**Answer:**
An **offset** is the unique sequential identifier of a message in a partition. The **committed offset** is the position that a consumer group has confirmed processing up to, stored in the `__consumer_offsets` topic. The committed offset represents the next message to be read after a restart. The difference between the latest offset and the committed offset is the **consumer lag**.

### Q2: Explain the trade-offs between auto and manual offset commit.

**Answer:**
**Auto commit** is simpler but offers weak guarantees. Offsets are committed periodically during `poll()`, regardless of whether messages were successfully processed. This can lead to data loss (if committed before processing) or duplicates (if committed after processing but not yet committed when crash occurs). **Manual commit** gives full control—you commit only after successful processing—providing at-least-once semantics. The trade-off is increased code complexity and slightly lower throughput due to commit overhead.

### Q3: What happens when auto.offset.reset is triggered?

**Answer:**
`auto.offset.reset` is triggered when a consumer has no committed offset (new group) or when the committed offset is out of range (offset expired or topic recreated). With `earliest`, the consumer reads from the beginning of available data. With `latest`, it reads only new messages. With `none`, an exception is thrown. In production, `earliest` is safer for data processing pipelines (no data loss), while `latest` is used for real-time monitoring where historical data isn't needed.

### Q4: How does Kafka store consumer offsets internally?

**Answer:**
Offsets are stored in the `__consumer_offsets` internal topic (50 partitions by default, replicated 3x, log-compacted). The key is `(group_id, topic, partition)` and the value is `(offset, leader_epoch, metadata, timestamp)`. The partition for a group is determined by `hash(group_id) % 50`. The broker hosting the leader of that partition is the Group Coordinator for that consumer group. Compaction ensures only the latest offset per key is retained.

### Q5: How would you implement exactly-once offset management?

**Answer:**
True exactly-once requires combining transactional producers with consumer offset commits in the same transaction. The consumer reads messages, processes them, produces output messages, and commits input offsets all within a single Kafka transaction. This uses `isolation.level=read_committed` on consumers and transactional producers with `beginTransaction()`, `sendOffsetsToTransaction()`, and `commitTransaction()`. Spring Kafka simplifies this with `@Transactional` and the `ChainedKafkaTransactionManager`.

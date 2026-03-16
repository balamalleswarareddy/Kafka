# Kafka Offset Management - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [Manual vs Automatic Commits](#manual-vs-automatic-commits)
3. [Commit Strategies](#commit-strategies)
4. [Per-Partition Offset Tracking](#per-partition-offset-tracking)
5. [Seek Operations](#seek-operations)
6. [Offset Storage Internals](#offset-storage-internals)
7. [Offset Expiry and Recovery](#offset-expiry-and-recovery)
8. [External Offset Storage](#external-offset-storage)
9. [Spring Boot Offset Management](#spring-boot-offset-management)
10. [Common Mistakes](#common-mistakes)
11. [Interview Questions](#interview-questions)

---

## Introduction

Offset management is the consumer's way of tracking progress. The strategy you choose directly impacts whether you get at-most-once, at-least-once, or exactly-once processing semantics.

---

## Manual vs Automatic Commits

### Auto Commit

```
Auto Commit Flow:
  poll() → auto-commits previous batch offsets → returns new batch
  
Timeline with auto.commit.interval.ms=5000:
  t=0s:  poll() → returns records 0-99, commits nothing (first poll)
  t=2s:  processing records...
  t=4s:  processing complete
  t=5s:  poll() → commits offset 100, returns records 100-199
  
  If crash at t=3s: offset NOT yet committed
  → Records 0-99 will be reprocessed (at-least-once)
  
  If auto.commit.interval.ms=0:
  Every poll() commits immediately
  → Close to at-most-once (commit before processing new batch)
```

### Manual Commit Types

```
commitSync():
  - Blocks until broker confirms
  - Retries on retriable errors
  - Throws on non-retriable errors
  - Use when: data loss is unacceptable

commitAsync():
  - Non-blocking, fire-and-forget
  - Callback for success/failure notification
  - No retries (to avoid out-of-order commits)
  - Use when: throughput is critical

Combined pattern:
  - commitAsync() during normal processing (fast)
  - commitSync() during shutdown/rebalance (reliable)
```

---

## Commit Strategies

### Strategy 1: Commit Per Record

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
        consumer.commitSync(Map.of(
            new TopicPartition(record.topic(), record.partition()),
            new OffsetAndMetadata(record.offset() + 1)
        ));
    }
}
// Pros: Minimal reprocessing on failure (at most 1 message)
// Cons: Very slow (commit roundtrip per message)
```

### Strategy 2: Commit Per Batch

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
    consumer.commitSync();  // Commit all at once
}
// Pros: Good throughput
// Cons: Entire batch reprocessed on failure
```

### Strategy 3: Commit Per N Records

```java
int count = 0;
final int COMMIT_INTERVAL = 100;

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
        if (++count % COMMIT_INTERVAL == 0) {
            consumer.commitAsync();
        }
    }
}
// Pros: Balance between throughput and reprocessing window
// Cons: Up to N records may be reprocessed
```

### Strategy 4: Commit Per Partition

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (TopicPartition partition : records.partitions()) {
        List<ConsumerRecord<String, String>> partRecords = records.records(partition);
        for (ConsumerRecord<String, String> record : partRecords) {
            process(record);
        }
        long lastOffset = partRecords.get(partRecords.size() - 1).offset();
        consumer.commitSync(Map.of(
            partition, new OffsetAndMetadata(lastOffset + 1)
        ));
    }
}
// Pros: Fine-grained control, good for ordered processing
// Cons: More commit calls than per-batch
```

---

## Seek Operations

### Types of Seek

```java
// Seek to beginning (replay all messages)
consumer.seekToBeginning(consumer.assignment());

// Seek to end (skip to latest)
consumer.seekToEnd(consumer.assignment());

// Seek to specific offset
consumer.seek(new TopicPartition("orders", 0), 5000);

// Seek to timestamp
Map<TopicPartition, Long> timestamps = consumer.assignment().stream()
    .collect(Collectors.toMap(tp -> tp, tp -> targetTimestamp));
Map<TopicPartition, OffsetAndTimestamp> offsets = 
    consumer.offsetsForTimes(timestamps);
offsets.forEach((tp, oat) -> {
    if (oat != null) consumer.seek(tp, oat.offset());
});
```

### Use Cases for Seek

```
1. Replay events after bug fix:
   consumer.seekToBeginning(assignment);
   // Reprocess all messages with fixed logic

2. Skip corrupted messages:
   consumer.seek(partition, corruptedOffset + 1);
   // Skip past the problematic message

3. Time-based replay:
   // Reprocess all events from last hour
   long oneHourAgo = Instant.now().minus(1, HOURS).toEpochMilli();
   consumer.offsetsForTimes(timestampMap);
   
4. Catch up to latest:
   consumer.seekToEnd(assignment);
   // Skip all historical messages
```

---

## Offset Storage Internals

```
__consumer_offsets topic internals:

Offset Commit Record:
┌──────────────────────────────────────────────────┐
│ Key:                                              │
│   group_id (String)                               │
│   topic (String)                                  │
│   partition (int32)                                │
│                                                   │
│ Value:                                            │
│   offset (int64)                                  │
│   leader_epoch (int32)                            │
│   metadata (String) - optional user metadata      │
│   commit_timestamp (int64)                        │
│   expire_timestamp (int64)                        │
│                                                   │
│ The topic uses log compaction:                    │
│   - Only latest offset per (group,topic,partition)│
│   - Old commits are cleaned up                    │
│   - Offsets expire after offsets.retention.minutes │
└──────────────────────────────────────────────────┘
```

---

## Offset Expiry and Recovery

```
Offset Retention:
  offsets.retention.minutes = 10080 (7 days default)

If consumer group is INACTIVE for > 7 days:
  All committed offsets are DELETED from __consumer_offsets

On restart:
  Consumer has no committed offset
  → auto.offset.reset policy kicks in:
    "earliest" → read from beginning (safe, may reprocess)
    "latest" → read from end (may miss messages)
    "none" → throw exception (explicit handling required)

Prevention:
  - Monitor inactive consumer groups
  - Set retention > your longest expected downtime
  - Use "earliest" for processing pipelines
  - Use "latest" for monitoring/alerting consumers
```

---

## External Offset Storage

```java
// Store offsets in database for exactly-once with external systems
@Service
public class DatabaseOffsetStore {
    
    @Autowired
    private JdbcTemplate jdbc;

    // Save offset atomically with processed data
    @Transactional
    public void processAndCommit(ConsumerRecord<String, Order> record) {
        // 1. Process the order (save to database)
        jdbc.update("INSERT INTO orders (id, data) VALUES (?, ?)",
            record.value().getId(), record.value().toJson());
        
        // 2. Save offset in SAME transaction
        jdbc.update("""
            INSERT INTO kafka_offsets (consumer_group, topic, partition_id, offset_val)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (consumer_group, topic, partition_id)
            DO UPDATE SET offset_val = ?
            """,
            "order-group", record.topic(), record.partition(), 
            record.offset() + 1, record.offset() + 1);
        
        // If either fails, both roll back → exactly-once!
    }

    // On startup, seek to stored offsets
    public void seekToStoredOffsets(Consumer<?, ?> consumer, 
                                     Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            Long offset = jdbc.queryForObject(
                "SELECT offset_val FROM kafka_offsets WHERE consumer_group=? AND topic=? AND partition_id=?",
                Long.class, "order-group", tp.topic(), tp.partition());
            
            if (offset != null) {
                consumer.seek(tp, offset);
            }
        }
    }
}
```

---

## Spring Boot Offset Management

### AckMode Detailed

```java
// RECORD: Commit after each @KafkaListener invocation
factory.getContainerProperties().setAckMode(AckMode.RECORD);

// BATCH: Commit after all records from poll() processed (DEFAULT)
factory.getContainerProperties().setAckMode(AckMode.BATCH);

// MANUAL: Call Acknowledgment.acknowledge() to commit
factory.getContainerProperties().setAckMode(AckMode.MANUAL);

// MANUAL_IMMEDIATE: Same as MANUAL but commits immediately
factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
```

```java
@Component
public class ManualOffsetConsumer {

    @KafkaListener(topics = "orders", groupId = "manual-group",
                   containerFactory = "manualFactory")
    public void process(ConsumerRecord<String, Order> record,
                        Acknowledgment ack) {
        try {
            orderService.process(record.value());
            ack.acknowledge();  // Commit offset
        } catch (RetryableException e) {
            // Don't ack → will be redelivered
            ack.nack(Duration.ofSeconds(10));  // Retry after 10s
        } catch (PoisonPillException e) {
            // Bad message, skip it
            log.error("Poison pill at offset {}", record.offset());
            ack.acknowledge();  // Skip by committing
            sendToDLQ(record);
        }
    }
}
```

---

## Common Mistakes

### Mistake 1: Committing Offset Instead of Offset+1

```java
// BAD: Commits the offset of the LAST read message
consumer.commitSync(Map.of(tp, new OffsetAndMetadata(record.offset())));
// On restart: reads from this offset again → duplicate!

// GOOD: Commit NEXT offset to read
consumer.commitSync(Map.of(tp, new OffsetAndMetadata(record.offset() + 1)));
```

### Mistake 2: Async Commit Without Final Sync

```java
// BAD: Only async commits → last batch may be lost on shutdown
while (running) {
    records = consumer.poll(...);
    process(records);
    consumer.commitAsync();  // May not complete before shutdown
}

// GOOD: Sync commit on shutdown
try {
    while (running) {
        records = consumer.poll(...);
        process(records);
        consumer.commitAsync();
    }
} finally {
    consumer.commitSync();  // Ensure final offsets committed
    consumer.close();
}
```

---

## Interview Questions

### Q1: Why would you use manual offset commit instead of auto-commit?

**Answer:**
Manual commit gives precise control over when offsets are committed, enabling at-least-once processing guarantees. With auto-commit, offsets may be committed before processing completes (data loss) or not committed when processing succeeds (reprocessing). Manual commit ensures the offset is committed only after successful processing. It also enables per-record or per-partition granularity and integration with external offset stores for exactly-once semantics.

### Q2: How would you implement exactly-once processing with an external database?

**Answer:**
Store the Kafka offset in the same database transaction as the processed data. On consumer startup, read the stored offset and seek to it. This way, either both the data and offset are committed (success) or neither is (rollback). The consumer always resumes from the last successfully processed offset. This avoids both data loss and duplicates, achieving effectively exactly-once semantics with the external system.

### Q3: What happens when a consumer's committed offset is out of range?

**Answer:**
This occurs when the committed offset points to data that has been deleted due to retention policy. The consumer receives an `OffsetOutOfRangeException`, and the `auto.offset.reset` policy determines behavior: `earliest` resumes from the oldest available data, `latest` skips to the newest data, and `none` throws an exception requiring manual intervention. This is common after extended consumer downtime exceeding the topic's retention period.

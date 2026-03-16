# Apache Kafka Topics and Partitions - Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [What Are Kafka Topics?](#what-are-kafka-topics)
3. [Understanding Partitions](#understanding-partitions)
4. [Internal Log Structure](#internal-log-structure)
5. [Partition Assignment and Distribution](#partition-assignment-and-distribution)
6. [Message Ordering Guarantees](#message-ordering-guarantees)
7. [Partition Strategies](#partition-strategies)
8. [Replication and Leadership](#replication-and-leadership)
9. [Performance Implications](#performance-implications)
10. [Production Scenarios](#production-scenarios)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Topics and partitions are the fundamental data structures in Apache Kafka. Understanding them deeply is crucial for designing scalable, performant, and reliable Kafka systems. This document explains how topics and partitions work internally, why they're designed this way, and how to use them effectively in production.

### Learning Objectives

By the end of this document, you will understand:
- The internal structure of topics and partitions
- How Kafka stores data on disk (log segments)
- Partition assignment algorithms
- Ordering guarantees and their limitations
- How to choose the right number of partitions
- Performance implications of partition design
- Production patterns and anti-patterns

---

## What Are Kafka Topics?

### Definition

A **topic** is a logical category or feed name to which records are published and from which records are consumed.

### Analogy

Think of topics like:
- **Folders** in a file system
- **Tables** in a database
- **Channels** in Slack
- **Queues** in traditional messaging (but better)

### Topic Characteristics

```
┌─────────────────────────────────────────────────────────────┐
│                      KAFKA TOPIC                             │
│                                                              │
│  Name: "user-clicks"                                        │
│  Partitions: 3                                              │
│  Replication Factor: 2                                      │
│  Retention: 7 days                                          │
│  Cleanup Policy: delete                                     │
│                                                              │
│  Current Size: 1.2 TB                                       │
│  Message Count: ~5 billion                                  │
│  Throughput: 50K msg/sec                                    │
└─────────────────────────────────────────────────────────────┘
```

### Topic Configuration

Topics are configured with several important parameters:

```java
// Topic Creation (Admin API)
NewTopic topic = new NewTopic("order-events", 3, (short) 2);

Map<String, String> configs = new HashMap<>();
configs.put(TopicConfig.RETENTION_MS_CONFIG, "604800000"); // 7 days
configs.put(TopicConfig.SEGMENT_MS_CONFIG, "86400000");    // 1 day
configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, "delete");
configs.put(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy");
configs.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2");

topic.configs(configs);
```

**Key Configurations**:

1. **retention.ms**: How long messages are kept (time-based)
2. **retention.bytes**: Maximum size before cleanup (size-based)
3. **segment.ms**: How often to roll new log segment
4. **cleanup.policy**: `delete` or `compact`
5. **compression.type**: `none`, `gzip`, `snappy`, `lz4`, `zstd`
6. **min.insync.replicas**: Minimum replicas that must acknowledge

### Why Topics Exist

**Problem**: Without topics, all messages would be in one giant stream.

**Solution**: Topics provide:
- **Logical separation** of different data types
- **Independent scaling** (different partitions per topic)
- **Security boundaries** (ACLs per topic)
- **Retention policies** (different retention per topic)
- **Consumer isolation** (consumers subscribe to specific topics)

---

## Understanding Partitions

### What Are Partitions?

**Partitions** are the unit of parallelism in Kafka. Each partition is an ordered, immutable sequence of records that is continually appended to.

### Visual Representation

```
Topic: "order-events" (3 partitions)

┌─────────────────────────────────────────────────────────────┐
│ Partition 0                                                  │
│ ┌────┬────┬────┬────┬────┬────┬────┬────┬────┐            │
│ │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │ 7  │ 8  │ ...        │
│ └────┴────┴────┴────┴────┴────┴────┴────┴────┘            │
│   ▲                                           ▲             │
│   Oldest                                  Newest             │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│ Partition 1                                                  │
│ ┌────┬────┬────┬────┬────┬────┬────┬────┬────┐            │
│ │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │ 7  │ 8  │ ...        │
│ └────┴────┴────┴────┴────┴────┴────┴────┴────┘            │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│ Partition 2                                                  │
│ ┌────┬────┬────┬────┬────┬────┬────┬────┬────┐            │
│ │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │ 7  │ 8  │ ...        │
│ └────┴────┴────┴────┴────┴────┴────┴────┴────┘            │
└─────────────────────────────────────────────────────────────┘

Each partition:
- Is an ordered sequence (0, 1, 2, 3, ...)
- Has its own independent offsets
- Can be on different brokers
- Can be read/written in parallel
```

### Key Partition Properties

1. **Immutable**: Once written, messages never change
2. **Append-Only**: New messages always go to the end
3. **Ordered**: Messages have sequential offsets within partition
4. **Independent**: Different partitions don't share order
5. **Durable**: Persisted to disk (optionally replicated)

### Why Partitions Exist

**Problem**: Single log can't handle millions of messages per second.

**Solution**: Partitions enable:
- **Parallelism**: Multiple consumers read different partitions simultaneously
- **Scalability**: Add more partitions = add more throughput
- **Distribution**: Partitions spread across cluster
- **Fault Tolerance**: Each partition can be replicated
- **Ordering**: Strict ordering within each partition

---

## Internal Log Structure

### How Kafka Stores Data

Kafka stores data in **log segments** on disk. Understanding this is crucial for performance tuning.

### Partition Directory Structure

```
/var/lib/kafka/data/
└── order-events-0/              # Topic: order-events, Partition: 0
    ├── 00000000000000000000.log    # Log segment (messages)
    ├── 00000000000000000000.index  # Offset index
    ├── 00000000000000000000.timeindex  # Timestamp index
    ├── 00000000000005000000.log    # Next segment
    ├── 00000000000005000000.index
    ├── 00000000000005000000.timeindex
    ├── 00000000000010000000.log    # Current active segment
    ├── 00000000000010000000.index
    ├── 00000000000010000000.timeindex
    └── leader-epoch-checkpoint     # Leader epoch info
```

**File Naming**: `<base-offset>.log`
- Base offset is the offset of the first message in that segment
- Example: `00000000000005000000.log` starts at offset 5,000,000

### Log Segment Anatomy

```
┌──────────────────────────────────────────────────────────────┐
│                   LOG SEGMENT                                 │
│                                                               │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐            │
│  │ Message 0  │  │ Message 1  │  │ Message 2  │  ...       │
│  │            │  │            │  │            │            │
│  │ Offset: 0  │  │ Offset: 1  │  │ Offset: 2  │            │
│  │ Size: 128B │  │ Size: 256B │  │ Size: 512B │            │
│  │ Key: key1  │  │ Key: key2  │  │ Key: key3  │            │
│  │ Value: ... │  │ Value: ... │  │ Value: ... │            │
│  │ Timestamp  │  │ Timestamp  │  │ Timestamp  │            │
│  │ Headers    │  │ Headers    │  │ Headers    │            │
│  └────────────┘  └────────────┘  └────────────┘            │
│                                                               │
└──────────────────────────────────────────────────────────────┘
```

### Message Format (On Disk)

```
Message Structure (Kafka 0.11+):

┌─────────────────────────────────────────────────────────────┐
│  Length (4 bytes)           : Message size                   │
│  Attributes (1 byte)        : Compression, timestamp type    │
│  Timestamp Delta (varlong)  : Offset from base timestamp    │
│  Offset Delta (varint)      : Offset from base offset       │
│  Key Length (varint)        : Length of key (-1 if null)    │
│  Key (N bytes)              : Message key                    │
│  Value Length (varint)      : Length of value               │
│  Value (N bytes)            : Message payload                │
│  Headers Count (varint)     : Number of headers             │
│  Headers (N bytes)          : Key-value headers             │
└─────────────────────────────────────────────────────────────┘
```

### Index Files

Kafka maintains two index files per segment for fast lookup:

**Offset Index** (`.index`):
```
Maps: Offset → File Position

Example:
Offset 0     → Position 0
Offset 1000  → Position 128000
Offset 2000  → Position 256000
...

[Not every message, but periodic snapshots]
```

**Time Index** (`.timeindex`):
```
Maps: Timestamp → Offset

Example:
Timestamp 1710000000000 → Offset 0
Timestamp 1710003600000 → Offset 5000
Timestamp 1710007200000 → Offset 10000
...

[Used for time-based queries]
```

### How Kafka Finds a Message

**Scenario**: Consumer wants to read offset 7,500 from partition 0

```
Step 1: Find the right segment
  - Look at segment file names
  - 00000000000005000000.log starts at 5000
  - 00000000000010000000.log starts at 10000
  - Offset 7500 is in segment starting at 5000

Step 2: Use offset index
  - Open 00000000000005000000.index
  - Find largest offset <= 7500
  - Index says: Offset 7000 → Position 896000

Step 3: Sequential scan from position
  - Seek to file position 896000
  - Read messages sequentially until offset 7500
  - Sequential I/O is FAST (why Kafka is fast!)

Step 4: Return message
```

### Log Segment Rolling

Kafka creates new segments based on:

```
segment.ms=86400000        # Roll every 24 hours
segment.bytes=1073741824   # Roll at 1GB
```

**Rolling Process**:
```
1. Current segment reaches limit (time or size)
2. Close current segment
3. Create new segment with next offset
4. Start writing to new segment
5. Old segments eligible for deletion based on retention
```

### Log Compaction (Alternative to Deletion)

For topics with `cleanup.policy=compact`:

```
Before Compaction:
Offset: 0    1    2    3    4    5    6    7
Key:    A    B    A    C    A    B    D    C
Value:  1    2    3    4    5    6    7    8

After Compaction (keeps latest value per key):
Offset: 4    5    6    7
Key:    A    B    D    C
Value:  5    6    7    8

[Earlier messages with same key are deleted]
```

**Use Cases**:
- Database change capture (CDC)
- Configuration/metadata topics
- Caching scenarios
- State stores in Kafka Streams

---

## Partition Assignment and Distribution

### How Messages Are Assigned to Partitions

When a producer sends a message, Kafka decides which partition it goes to.

### Assignment Algorithm

```java
// Kafka's Partitioning Logic

if (message.key() == null) {
    // No key: Round-robin or sticky partitioning
    partition = nextPartition(); // Cycles through partitions
} else {
    // With key: Hash-based partitioning
    partition = hash(message.key()) % numPartitions;
}
```

### Detailed Partitioning Strategies

#### 1. **No Key (Round-Robin/Sticky)**

```
Producer sends 9 messages with no key:

Message 1 → Partition 0
Message 2 → Partition 1  
Message 3 → Partition 2
Message 4 → Partition 0  [cycle repeats]
Message 5 → Partition 1
Message 6 → Partition 2
Message 7 → Partition 0
Message 8 → Partition 1
Message 9 → Partition 2

Result: Even distribution, but NO ordering guarantee
```

**Sticky Partitioner** (Kafka 2.4+):
```
Instead of cycling per message, batch messages to same partition:

Batch 1 (messages 1-1000)  → Partition 0
Batch 2 (messages 1001-2000) → Partition 1
Batch 3 (messages 2001-3000) → Partition 2

Benefits: Better batching, higher throughput
```

#### 2. **With Key (Hash-Based)**

```java
// Hash-based partitioning
String orderId = "ORDER-123";
int partition = hash(orderId) % 3;

// Example:
hash("ORDER-123") = 98765
partition = 98765 % 3 = 0

// All messages with key "ORDER-123" go to Partition 0
```

**Benefits**:
- Messages with same key → same partition
- Guarantees ordering for that key
- Related events stay together

**Example**:
```
Order lifecycle events:

OrderCreated(ORDER-123)    → hash(ORDER-123) → Partition 0
PaymentReceived(ORDER-123) → hash(ORDER-123) → Partition 0  
OrderShipped(ORDER-123)    → hash(ORDER-123) → Partition 0
OrderDelivered(ORDER-123)  → hash(ORDER-123) → Partition 0

[All events for ORDER-123 maintain strict order]
```

#### 3. **Custom Partitioner**

```java
public class CustomerPartitioner implements Partitioner {
    
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                        Object value, byte[] valueBytes, Cluster cluster) {
        
        // Custom logic
        String customerId = (String) key;
        
        // VIP customers go to partition 0 (dedicated resources)
        if (isVIP(customerId)) {
            return 0;
        }
        
        // Others distributed across remaining partitions
        int numPartitions = cluster.partitionCountForTopic(topic);
        return (Math.abs(customerId.hashCode()) % (numPartitions - 1)) + 1;
    }
    
    private boolean isVIP(String customerId) {
        return customerId.startsWith("VIP-");
    }
}
```

**Configuration**:
```properties
spring.kafka.producer.properties.partitioner.class=com.example.CustomerPartitioner
```

### Partition Distribution Across Brokers

Topics are distributed across the Kafka cluster:

```
Cluster: 3 Brokers
Topic: order-events (6 partitions, replication factor 2)

Broker 1:
  - Partition 0 (Leader)
  - Partition 3 (Leader)
  - Partition 1 (Follower)
  - Partition 4 (Follower)

Broker 2:
  - Partition 1 (Leader)
  - Partition 4 (Leader)
  - Partition 2 (Follower)
  - Partition 5 (Follower)

Broker 3:
  - Partition 2 (Leader)
  - Partition 5 (Leader)
  - Partition 0 (Follower)
  - Partition 3 (Follower)

[Balanced distribution of leaders and followers]
```

**Kafka ensures**:
- Even distribution of partition leaders
- Followers spread across different brokers
- No single point of failure

---

## Message Ordering Guarantees

### Ordering Rules in Kafka

**CRITICAL UNDERSTANDING**: Kafka guarantees ordering **within a partition**, not across partitions.

### Per-Partition Ordering

```
Topic: user-actions (3 partitions)

Timeline of events for User A:

T1: Login       → hash(UserA) → Partition 0, Offset 100
T2: View Item   → hash(UserA) → Partition 0, Offset 101
T3: Add to Cart → hash(UserA) → Partition 0, Offset 102
T4: Checkout    → hash(UserA) → Partition 0, Offset 103

Consumer reads Partition 0 in order: 100 → 101 → 102 → 103

✅ Order maintained for User A
```

### No Ordering Across Partitions

```
Timeline of events for different users:

T1: User A Login     → Partition 0, Offset 100
T2: User B Login     → Partition 1, Offset 50
T3: User C Login     → Partition 2, Offset 75
T4: User A View Item → Partition 0, Offset 101

Consumer Group with 3 consumers:
- Consumer 1 reads Partition 0: sees A's login, then A's view
- Consumer 2 reads Partition 1: sees B's login
- Consumer 3 reads Partition 2: sees C's login

❌ Global timeline NOT maintained across users
✅ But each user's actions are ordered
```

### Production Scenario: Order Processing

**Requirement**: Process order lifecycle events in order

**Wrong Approach** (No Key):
```java
// Producer
kafkaTemplate.send("orders", orderCreatedEvent);   // → Partition 0
kafkaTemplate.send("orders", paymentProcessedEvent); // → Partition 1 (!)
kafkaTemplate.send("orders", itemShippedEvent);     // → Partition 2 (!)

❌ Events can arrive out of order
```

**Correct Approach** (With Key):
```java
// Producer
String orderId = "ORDER-123";
kafkaTemplate.send("orders", orderId, orderCreatedEvent);   // → Partition X
kafkaTemplate.send("orders", orderId, paymentProcessedEvent); // → Partition X
kafkaTemplate.send("orders", orderId, itemShippedEvent);     // → Partition X

✅ All events for ORDER-123 in same partition → ordered
```

### Ordering and Retries

**Problem**: Producer retries can break ordering

```
Producer settings:
  max.in.flight.requests.per.connection=5
  retries=3

Scenario:
Batch 1 (Msg A) → Sent to broker
Batch 2 (Msg B) → Sent to broker
Batch 1 → FAILED (network issue)
Batch 2 → SUCCESS (Msg B written)
Batch 1 → RETRY → SUCCESS (Msg A written)

Result: B written before A ❌ Order broken!
```

**Solution**: Enable idempotence

```properties
enable.idempotence=true
max.in.flight.requests.per.connection=5

# With idempotence:
# - Producer ID assigned
# - Sequence numbers added
# - Broker rejects out-of-order messages
# - Ordering maintained even with retries ✅
```

---

## Partition Strategies

### How Many Partitions?

**The Million Dollar Question**: How many partitions should my topic have?

#### Factors to Consider

```
┌─────────────────────────────────────────────────────────────┐
│            PARTITION COUNT CONSIDERATIONS                    │
│                                                              │
│  ↑ More Partitions:                                         │
│    ✅ Higher throughput                                     │
│    ✅ More parallelism                                      │
│    ✅ Better load distribution                              │
│    ❌ More file handles                                     │
│    ❌ Longer rebalancing                                    │
│    ❌ Higher end-to-end latency                             │
│                                                              │
│  ↓ Fewer Partitions:                                        │
│    ✅ Simpler management                                    │
│    ✅ Faster rebalancing                                    │
│    ✅ Lower resource usage                                  │
│    ❌ Lower throughput                                      │
│    ❌ Less parallelism                                      │
└─────────────────────────────────────────────────────────────┘
```

#### Calculation Formula

```
Partitions = max(
    Target Throughput / Producer Throughput per Partition,
    Target Throughput / Consumer Throughput per Partition
)

Example:
- Target throughput: 1 GB/sec
- Producer can send: 100 MB/sec per partition
- Consumer can process: 50 MB/sec per partition

Partitions = max(
    1000 / 100 = 10,
    1000 / 50 = 20
) = 20 partitions

✅ Start with 20 partitions
```

#### Real-World Guidelines

```
Low Volume (<1K msg/sec):      1-3 partitions
Medium Volume (1K-10K):        3-10 partitions
High Volume (10K-100K):        10-50 partitions
Very High Volume (>100K):      50-100+ partitions

LinkedIn runs topics with 2000+ partitions!
```

#### Benchmarking Approach

```bash
# Producer benchmark
kafka-producer-perf-test \
  --topic test \
  --num-records 10000000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092

# Consumer benchmark
kafka-consumer-perf-test \
  --topic test \
  --messages 10000000 \
  --threads 1 \
  --broker-list localhost:9092
```

### Increasing Partitions

You can **increase** partitions but **never decrease**:

```bash
# Increase partitions
kafka-topics --bootstrap-server localhost:9092 \
  --alter --topic orders \
  --partitions 10

# Before: 5 partitions
# After: 10 partitions
```

**Warning**: Increasing partitions breaks key-based ordering!

```
Before (5 partitions):
hash("ORDER-123") % 5 = 3  → Partition 3

After (10 partitions):
hash("ORDER-123") % 10 = 8 → Partition 8 ❌

[Same key now goes to different partition!]
```

**Best Practice**: Choose partition count carefully upfront. Over-provision if unsure.

---

## Summary

### Key Takeaways

1. **Topics** are logical categories; **Partitions** are physical subdivisions for parallelism

2. **Kafka stores data** in append-only log segments with offset and time indexes

3. **Partitioning strategies**:
   - No key → Round-robin/sticky (no ordering)
   - With key → Hash-based (ordering per key)
   - Custom → Application-specific logic

4. **Ordering guarantees**:
   - ✅ Guaranteed within a partition
   - ❌ Not guaranteed across partitions

5. **Partition count**:
   - Higher = more throughput, more complexity
   - Calculate based on target throughput
   - Can increase but never decrease
   - Choose wisely upfront

6. **Idempotence** is critical for maintaining order with retries

---

## Interview Questions

**Q: Explain Kafka's log structure and how it achieves high performance.**

**A**: Kafka uses an append-only log structure where messages are written sequentially to disk segments. This leverages OS page cache and sequential I/O, which is 100-1000x faster than random I/O. Kafka also uses zero-copy transfer (sendfile system call) to move data from disk to network without copying to application memory. Index files enable O(1) offset lookups. This design allows Kafka to achieve millions of messages per second with millisecond latency.

**Q: How does Kafka guarantee message ordering?**

**A**: Kafka guarantees ordering within a partition but not across partitions. Messages with the same key go to the same partition (via hash-based partitioning), ensuring order for related events. To maintain order with retries, enable producer idempotence (enable.idempotence=true), which assigns sequence numbers to messages and prevents out-of-order writes even when retries occur.

**Q: How many partitions should a topic have?**

**A**: Calculate based on throughput requirements: Partitions = max(Target Throughput / Producer Throughput per Partition, Target Throughput / Consumer Throughput per Partition). Also consider: more partitions = higher throughput but longer rebalancing time. Start with 10-20 for most use cases. Can increase later but never decrease. LinkedIn uses 2000+ partitions for high-volume topics.

**Q: What happens if you increase the number of partitions for a topic that uses keyed messages?**

**A**: Increasing partitions breaks key-based ordering because the hash modulo changes. Messages with the same key that previously went to one partition will now be distributed differently. Example: hash(key) % 5 = 3 becomes hash(key) % 10 = 8. This is why partition count should be chosen carefully upfront and over-provisioned if uncertain.

**Q: Explain log compaction vs log deletion.**

**A**: 
- **Log deletion** (cleanup.policy=delete): Removes old segments based on time (retention.ms) or size (retention.bytes). Used for event streams where old events aren't needed.
- **Log compaction** (cleanup.policy=compact): Keeps at least the latest value for each key, deleting older values. Used for changelog topics, configuration, or state stores. Guarantees that consumers eventually see the latest value for every key.

---

**Continue to**: [03-brokers-and-clusters.md](./03-brokers-and-clusters.md)

---

**© 2025 Kafka Deep Learning Knowledge Base**

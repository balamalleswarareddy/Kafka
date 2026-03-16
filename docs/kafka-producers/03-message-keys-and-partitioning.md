# Message Keys and Partitioning - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [What are Message Keys?](#what-are-message-keys)
3. [Keyed vs Non-Keyed Messages](#keyed-vs-non-keyed-messages)
4. [Default Partitioner](#default-partitioner)
5. [Sticky Partitioner](#sticky-partitioner)
6. [Custom Partitioners](#custom-partitioners)
7. [Key Design Strategies](#key-design-strategies)
8. [Partition Count and Keys](#partition-count-and-keys)
9. [Hot Partitions and Skew](#hot-partitions-and-skew)
10. [Spring Boot Implementation](#spring-boot-implementation)
11. [Common Mistakes](#common-mistakes)
12. [Interview Questions](#interview-questions)

---

## Introduction

Message keys are fundamental to how Kafka distributes and orders data across partitions. The choice of key directly impacts ordering guarantees, load distribution, and downstream processing patterns.

### Learning Objectives
- Understand the role of message keys in partition assignment
- Master default and custom partitioning strategies
- Design effective key strategies for real-world scenarios
- Handle hot partitions and data skew

---

## What are Message Keys?

```
Kafka Message Structure:
┌──────────────────────────────────────────────┐
│  Record                                       │
│  ┌────────────┐                               │
│  │ Key        │  Optional (can be null)       │
│  │ (bytes)    │  Used for partition routing    │
│  ├────────────┤                               │
│  │ Value      │  The actual message payload    │
│  │ (bytes)    │                               │
│  ├────────────┤                               │
│  │ Timestamp  │  Event time or ingestion time  │
│  ├────────────┤                               │
│  │ Headers    │  Key-value metadata pairs      │
│  └────────────┘                               │
└──────────────────────────────────────────────┘

Key Guarantees:
- Same key → always same partition (given constant partition count)
- Same partition → strict ordering
- Therefore: Same key → ordered messages
```

---

## Keyed vs Non-Keyed Messages

### With Key (Ordered by Entity)

```
Messages with key = orderId:

send(key="order-123", value={status:"CREATED"})  → Partition 2
send(key="order-123", value={status:"PAID"})     → Partition 2 (same!)
send(key="order-123", value={status:"SHIPPED"})  → Partition 2 (same!)

send(key="order-456", value={status:"CREATED"})  → Partition 0
send(key="order-456", value={status:"PAID"})     → Partition 0 (same!)

Result:
  Partition 0: [order-456:CREATED, order-456:PAID]
  Partition 2: [order-123:CREATED, order-123:PAID, order-123:SHIPPED]
  
  Order of events for each order is preserved!
```

### Without Key (Round-Robin / Sticky)

```
Messages with key = null:

send(key=null, value="msg1")  → Partition 0  (sticky batch)
send(key=null, value="msg2")  → Partition 0  (same batch)
send(key=null, value="msg3")  → Partition 0  (same batch)
[batch full or linger.ms expired]
send(key=null, value="msg4")  → Partition 1  (next sticky batch)
send(key=null, value="msg5")  → Partition 1

Result: Even distribution across partitions
  But NO ordering guarantee between messages
```

---

## Default Partitioner

### Murmur2 Hash

```
Default Partitioner Algorithm:

If key != null:
  partition = murmur2(key.bytes) % numPartitions
  
If key == null:
  Use Sticky Partitioner (batch to random partition)

Example with 6 partitions:
  murmur2("user-100") % 6 = 3  → Partition 3
  murmur2("user-200") % 6 = 1  → Partition 1
  murmur2("user-100") % 6 = 3  → Partition 3 (always same!)
  
Properties of murmur2:
- Deterministic: same key → same hash
- Good distribution: keys spread evenly
- Fast: minimal CPU overhead
- Language-independent: same result in Java, Python, etc.
```

### Important: Partition Count Changes Break Key Mapping

```
BEFORE adding partitions (6 partitions):
  murmur2("user-100") % 6 = 3  → Partition 3

AFTER adding partitions (8 partitions):
  murmur2("user-100") % 8 = 5  → Partition 5  ← CHANGED!

Impact:
- Messages for "user-100" now go to a DIFFERENT partition
- Ordering guarantee for "user-100" is BROKEN
- Consumer processing "user-100" events may see them out of order

Solution: Plan partition count upfront, avoid changing it
```

---

## Sticky Partitioner

### How Sticky Partitioner Works

```
Old behavior (Round-Robin for null keys):
  msg1 → P0, msg2 → P1, msg3 → P2, msg4 → P0, msg5 → P1
  Every message goes to a different partition
  Small batches (one message each) → poor throughput

Sticky Partitioner (Kafka 2.4+, default):
  Batch 1: msg1 → P0, msg2 → P0, msg3 → P0 [batch full]
  Batch 2: msg4 → P2, msg5 → P2, msg6 → P2 [batch full]
  Batch 3: msg7 → P1, msg8 → P1, msg9 → P1 [batch full]
  
  Same partition per batch → larger batches → better compression
  → fewer requests → higher throughput

Sticky switches partition when:
  1. Current batch is full (batch.size)
  2. linger.ms expires
  3. Explicit partition request changes
```

---

## Custom Partitioners

### Implementing a Custom Partitioner

```java
public class PriorityPartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {
        
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();
        
        if (key == null) {
            // Round-robin for null keys
            return ThreadLocalRandom.current().nextInt(numPartitions);
        }
        
        String keyStr = (String) key;
        
        // Route high-priority messages to partition 0
        if (keyStr.startsWith("PRIORITY-HIGH")) {
            return 0;  // Dedicated partition for high priority
        }
        
        // Route by region
        if (keyStr.startsWith("US-")) {
            return Math.abs(keyStr.hashCode()) % (numPartitions / 2);
        }
        if (keyStr.startsWith("EU-")) {
            return (numPartitions / 2) + 
                   Math.abs(keyStr.hashCode()) % (numPartitions / 2);
        }
        
        // Default: hash-based
        return Math.abs(Utils.murmur2(keyBytes)) % numPartitions;
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}
```

### Registering Custom Partitioner

```java
// In producer configuration
config.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, 
    PriorityPartitioner.class.getName());

// Spring Boot
spring:
  kafka:
    producer:
      properties:
        partitioner.class: com.example.PriorityPartitioner
```

### Geo-Based Partitioner Example

```java
public class GeoPartitioner implements Partitioner {
    
    private static final Map<String, Integer> REGION_PARTITIONS = Map.of(
        "us-east", 0,
        "us-west", 1,
        "eu-west", 2,
        "eu-east", 3,
        "ap-south", 4,
        "ap-east", 5
    );
    
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {
        
        int numPartitions = cluster.partitionsForTopic(topic).size();
        
        if (key == null) {
            return ThreadLocalRandom.current().nextInt(numPartitions);
        }
        
        // Key format: "region:entityId" e.g., "us-east:user-123"
        String keyStr = (String) key;
        String region = keyStr.split(":")[0];
        
        return REGION_PARTITIONS.getOrDefault(region, 
            Math.abs(keyStr.hashCode()) % numPartitions);
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}
```

---

## Key Design Strategies

### Choosing the Right Key

```
┌──────────────────────────────────────────────────────────┐
│ Use Case              │ Recommended Key    │ Why          │
│──────────────────────│───────────────────│─────────────│
│ Order processing      │ orderId            │ Order events │
│                       │                    │ in sequence  │
│ User activity tracking│ userId             │ User events  │
│                       │                    │ ordered      │
│ IoT sensor data       │ deviceId           │ Per-device   │
│                       │                    │ ordering     │
│ Financial transactions│ accountId          │ Balance      │
│                       │                    │ consistency  │
│ Clickstream           │ sessionId          │ Session      │
│                       │                    │ coherence    │
│ Multi-tenant SaaS     │ tenantId           │ Tenant       │
│                       │                    │ isolation    │
│ Log aggregation       │ null (no key)      │ Even spread  │
│ Metrics               │ null or metricName │ Distribution │
└──────────────────────────────────────────────────────────┘
```

### Composite Keys

```java
// Composite key for fine-grained ordering
public class OrderEventKey {
    private String customerId;
    private String orderId;
    
    // Key: "customer-123:order-456"
    // All events for the same order go to same partition
    // Multiple orders from same customer also stay together
    public String toKafkaKey() {
        return customerId + ":" + orderId;
    }
}

// Usage
kafkaTemplate.send("orders", 
    orderEvent.toKafkaKey(),  // Key determines partition
    orderEvent);
```

---

## Hot Partitions and Skew

### The Problem

```
Skewed key distribution:
  Key "walmart"    → 50% of all messages → Partition 3 (overloaded!)
  Key "target"     → 20% of all messages → Partition 1
  Key "costco"     → 15% of all messages → Partition 5
  Other 1000 keys  → 15% of all messages → distributed

Partition 3: ████████████████████████████████ 50%
Partition 1: █████████████                    20%
Partition 5: ██████████                       15%
Partition 0: ████                              5%
Partition 2: ███                               5%
Partition 4: ███                               5%

Consumer for P3 is overwhelmed, others are idle!
```

### Solutions

```java
// Solution 1: Add random suffix to spread hot keys
public String spreadHotKey(String key, int spreadFactor) {
    int suffix = ThreadLocalRandom.current().nextInt(spreadFactor);
    return key + "-" + suffix;
}
// "walmart" becomes "walmart-0", "walmart-1", ..., "walmart-9"
// Spreads across 10 partitions instead of 1
// Trade-off: Lose per-key ordering

// Solution 2: Separate topic for hot keys
if (isHotKey(key)) {
    kafkaTemplate.send("orders-high-volume", key, event);
} else {
    kafkaTemplate.send("orders", key, event);
}

// Solution 3: Custom partitioner with weighted distribution
public int partition(...) {
    if (isHotKey(key)) {
        // Spread hot keys across multiple partitions
        return (Math.abs(key.hashCode()) + salt) % numPartitions;
    }
    return defaultPartition(key, numPartitions);
}
```

---

## Spring Boot Implementation

```java
@Service
public class OrderProducerService {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    // Send with key (ordered by orderId)
    public void sendOrderEvent(OrderEvent event) {
        kafkaTemplate.send("orders", event.getOrderId(), event);
    }

    // Send to specific partition
    public void sendToPartition(String topic, int partition, 
                                 String key, Object value) {
        kafkaTemplate.send(topic, partition, key, value);
    }

    // Send without key (round-robin/sticky)
    public void sendMetric(MetricEvent metric) {
        kafkaTemplate.send("metrics", null, metric);
    }

    // Send with headers
    public void sendWithHeaders(String topic, String key, Object value,
                                 Map<String, String> headers) {
        ProducerRecord<String, Object> record = 
            new ProducerRecord<>(topic, key, value);
        
        headers.forEach((k, v) -> 
            record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
        
        kafkaTemplate.send(record);
    }
}
```

---

## Common Mistakes

### Mistake 1: Using High-Cardinality Keys Without Need

```java
// BAD: UUID as key when ordering doesn't matter
kafkaTemplate.send("logs", UUID.randomUUID().toString(), logEntry);
// Every message gets a unique key → no ordering benefit
// Just use null key for better batching

// GOOD: null key for unordered data
kafkaTemplate.send("logs", null, logEntry);
```

### Mistake 2: Mutable Key Data

```java
// BAD: Key based on mutable field
kafkaTemplate.send("users", user.getEmail(), userEvent);
// If email changes, events for same user go to different partitions!

// GOOD: Key based on immutable identifier
kafkaTemplate.send("users", user.getUserId(), userEvent);
```

### Mistake 3: Changing Partition Count

```
# BAD: Adding partitions to a keyed topic
kafka-topics.sh --alter --topic orders --partitions 12
# All existing key→partition mappings are BROKEN

# GOOD: Plan partition count upfront
# If you must change: create a new topic, migrate data
```

---

## Interview Questions

### Q1: Why are message keys important in Kafka?

**Answer:**
Keys determine partition assignment. All messages with the same key go to the same partition, which guarantees ordering for that key. This is critical for scenarios like order processing (events for the same order must be processed in sequence) or user activity tracking. Without a key, messages are distributed via the sticky partitioner for even load distribution, but without ordering guarantees across messages.

### Q2: What happens to key-based routing when you add partitions?

**Answer:**
The partition assignment changes because `partition = murmur2(key) % numPartitions`. When `numPartitions` changes, the modulo result changes, so the same key may map to a different partition. This breaks ordering guarantees for in-flight and new messages. Old messages remain in their original partitions. This is why partition count should be planned upfront and not changed for keyed topics.

### Q3: How would you handle hot partitions caused by skewed keys?

**Answer:**
Options include: (1) Add a random suffix to hot keys to spread them across multiple partitions, at the cost of losing per-key ordering; (2) Use a custom partitioner that detects hot keys and distributes them differently; (3) Route hot keys to a dedicated topic with more partitions; (4) Accept the skew and scale the consumer for the hot partition.

### Q4: Explain the Sticky Partitioner for null keys.

**Answer:**
The Sticky Partitioner (default since Kafka 2.4) assigns all null-key messages in the same batch to the same random partition, then switches to a different partition for the next batch. This is better than round-robin (which sent each message to a different partition) because it creates larger, more efficient batches with better compression ratios and fewer network requests, improving throughput by 50%+ in benchmarks.

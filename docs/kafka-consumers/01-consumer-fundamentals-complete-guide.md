# Apache Kafka Consumers - Complete Guide (Part 1)

## Table of Contents
1. [Introduction to Kafka Consumers](#introduction-to-kafka-consumers)
2. [Consumer Architecture](#consumer-architecture)
3. [Consumer Groups Deep Dive](#consumer-groups-deep-dive)
4. [Partition Assignment Strategies](#partition-assignment-strategies)
5. [Consumer Rebalancing](#consumer-rebalancing)
6. [Offset Management](#offset-management)
7. [Consumer Configuration](#consumer-configuration)
8. [Poll Loop Internals](#poll-loop-internals)
9. [Production Patterns](#production-patterns)
10. [Interview Questions](#interview-questions)

---

## Introduction to Kafka Consumers

### What is a Kafka Consumer?

A **Kafka Consumer** is a client application that subscribes to (reads from) one or more Kafka topics and processes the stream of records.

### Consumer Responsibilities

```
┌─────────────────────────────────────────────────────────────┐
│                CONSUMER RESPONSIBILITIES                     │
│                                                              │
│  1. Subscribe to topics                                     │
│  2. Join consumer group (coordinate with other consumers)   │
│  3. Receive partition assignments                           │
│  4. Fetch messages from assigned partitions                 │
│  5. Deserialize messages                                    │
│  6. Process messages (business logic)                       │
│  7. Commit offsets (track progress)                         │
│  8. Handle rebalancing                                      │
└─────────────────────────────────────────────────────────────┘
```

### Consumer vs Consumer Group

**Critical Distinction**:

```
CONSUMER: Single instance reading from Kafka
┌──────────┐
│Consumer A│──> Reads from Partition 0, 1, 2
└──────────┘

CONSUMER GROUP: Multiple consumers working together
┌────────────────────────────────────────┐
│     Consumer Group "analytics"         │
│                                        │
│  ┌──────────┐  ┌──────────┐          │
│  │Consumer A│  │Consumer B│          │
│  │ Part 0,1 │  │ Part 2,3 │          │
│  └──────────┘  └──────────┘          │
└────────────────────────────────────────┘
```

---

## Consumer Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA CLUSTER                             │
│                                                              │
│  Topic: orders (4 partitions)                               │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  │
│  │ Part 0   │  │ Part 1   │  │ Part 2   │  │ Part 3   │  │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘  │
│       │              │              │              │        │
└───────┼──────────────┼──────────────┼──────────────┼────────┘
        │              │              │              │
        ▼              ▼              ▼              ▼
┌─────────────────────────────────────────────────────────────┐
│            CONSUMER GROUP "order-processors"                 │
│                                                              │
│  ┌─────────────────┐        ┌─────────────────┐           │
│  │   Consumer A    │        │   Consumer B    │           │
│  │                 │        │                 │           │
│  │  Assigned:      │        │  Assigned:      │           │
│  │  Partition 0    │        │  Partition 2    │           │
│  │  Partition 1    │        │  Partition 3    │           │
│  └─────────────────┘        └─────────────────┘           │
└─────────────────────────────────────────────────────────────┘
```

### Consumer Internal Components

```
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA CONSUMER                            │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Group Coordinator                                    │  │
│  │  - Manages group membership                          │  │
│  │  - Coordinates partition assignment                  │  │
│  │  - Handles heartbeats                                │  │
│  └──────────────────────────────────────────────────────┘  │
│                        │                                     │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Subscription State                                   │  │
│  │  - Subscribed topics                                 │  │
│  │  - Assigned partitions                               │  │
│  │  - Current positions (offsets)                       │  │
│  └──────────────────────────────────────────────────────┘  │
│                        │                                     │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Fetcher                                             │  │
│  │  - Fetches records from brokers                     │  │
│  │  - Maintains fetch queue                            │  │
│  │  - Handles deserialization                          │  │
│  └──────────────────────────────────────────────────────┘  │
│                        │                                     │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Offset Commit Manager                               │  │
│  │  - Commits offsets to Kafka                         │  │
│  │  - Auto or manual commits                           │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

---

## Consumer Groups Deep Dive

### What is a Consumer Group?

A **consumer group** is a set of consumers that cooperate to consume data from topics. Each partition is consumed by exactly one consumer within a group.

### Why Consumer Groups Exist

**Problem Without Consumer Groups**:
```
Topic with 4 partitions, 1 million msg/sec

Single Consumer:
- Must read all 4 partitions
- Can process ~250K msg/sec
- Bottleneck! 750K msg/sec backlog

Result: Consumer lag grows indefinitely ❌
```

**Solution With Consumer Groups**:
```
Topic with 4 partitions, 1 million msg/sec

Consumer Group with 4 consumers:
- Each consumer reads 1 partition
- Each processes ~250K msg/sec
- Total: 1 million msg/sec ✅

Result: No lag, scales perfectly!
```

### Consumer Group Rules

```
RULE 1: Each partition consumed by ONE consumer in a group
┌─────────────────────────────────────────────┐
│  Partition 0 ──> Consumer A                 │
│  Partition 1 ──> Consumer A                 │
│  Partition 2 ──> Consumer B                 │
│  Partition 3 ──> Consumer C                 │
└─────────────────────────────────────────────┘
✅ Valid: Each partition has one consumer

RULE 2: A consumer can handle multiple partitions
┌─────────────────────────────────────────────┐
│  Partition 0 ──┐                            │
│  Partition 1 ──┼──> Consumer A              │
│  Partition 2 ──┘                            │
│  Partition 3 ──> Consumer B                 │
└─────────────────────────────────────────────┘
✅ Valid: Consumer A handles 3 partitions

RULE 3: More consumers than partitions = idle consumers
┌─────────────────────────────────────────────┐
│  Partition 0 ──> Consumer A                 │
│  Partition 1 ──> Consumer B                 │
│  Partition 2 ──> Consumer C                 │
│                  Consumer D (IDLE) ⚠️       │
└─────────────────────────────────────────────┘
⚠️ Consumer D has no partitions (wasted resource)

OPTIMAL: Number of consumers <= Number of partitions
```

### Multiple Consumer Groups (Fan-Out)

Different consumer groups can independently consume the same topic:

```
Topic: order-events

┌──────────────────────────────────────────────────────────┐
│                    KAFKA CLUSTER                          │
│                                                           │
│  order-events (3 partitions)                             │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐              │
│  │ Part 0   │  │ Part 1   │  │ Part 2   │              │
│  └──────────┘  └──────────┘  └──────────┘              │
└──────────────────────────────────────────────────────────┘
         │              │              │
         ├──────────────┼──────────────┼─────> Group 1: payment-service
         │              │              │         (processes payments)
         │              │              │
         ├──────────────┼──────────────┼─────> Group 2: inventory-service
         │              │              │         (updates inventory)
         │              │              │
         └──────────────┴──────────────┴─────> Group 3: analytics-service
                                                 (calculates metrics)

[Each group maintains independent offsets]
[Each group processes ALL messages]
[Groups don't affect each other]
```

### Consumer Group Coordination

```
Step 1: Consumer joins group
Consumer ──> Group Coordinator (Broker)
         "I want to join group 'order-processors'"

Step 2: Group Coordinator assigns partitions
Group Coordinator:
  - Sees all consumers in group
  - Runs partition assignment strategy
  - Assigns partitions to consumers

Step 3: Consumers notified of assignments
Consumer A ← "You have partitions 0, 1"
Consumer B ← "You have partitions 2, 3"

Step 4: Consumers start consuming
Consumer A fetches from partitions 0, 1
Consumer B fetches from partitions 2, 3

Step 5: Heartbeats maintain membership
Every 3 seconds (default):
Consumer ──> Group Coordinator: "I'm alive"

If no heartbeat for 10 seconds:
  → Consumer considered dead
  → Rebalancing triggered
```

---

## Partition Assignment Strategies

### Overview

Kafka provides multiple strategies for assigning partitions to consumers.

```
┌─────────────────────────────────────────────────────────────┐
│            PARTITION ASSIGNMENT STRATEGIES                   │
│                                                              │
│  1. Range (Default)         - Assigns consecutive ranges    │
│  2. Round Robin             - Distributes evenly            │
│  3. Sticky                  - Minimizes reassignment        │
│  4. Cooperative Sticky      - Incremental rebalancing       │
│  5. Custom                  - Application-defined           │
└─────────────────────────────────────────────────────────────┘
```

### 1. Range Assignment (Default)

**Algorithm**: Divides partitions by number of consumers (per topic)

```
Scenario: 2 topics, 3 partitions each, 2 consumers

Topic A: Partitions 0, 1, 2
Topic B: Partitions 0, 1, 2

Range Assignment:
Consumer 1:
  - Topic A: Partitions 0, 1  (2 partitions)
  - Topic B: Partitions 0, 1  (2 partitions)
  Total: 4 partitions

Consumer 2:
  - Topic A: Partition 2      (1 partition)
  - Topic B: Partition 2      (1 partition)
  Total: 2 partitions

⚠️ Unbalanced! Consumer 1 has twice the load
```

**When to use**: Single topic consumption  
**Problem**: Imbalanced with multiple topics

### 2. Round Robin Assignment

**Algorithm**: Distributes partitions evenly across all consumers

```
Same scenario: 2 topics, 3 partitions each, 2 consumers

All partitions: A0, A1, A2, B0, B1, B2

Round Robin Assignment:
Consumer 1: A0, A2, B1  (3 partitions)
Consumer 2: A1, B0, B2  (3 partitions)

✅ Balanced! Both consumers have equal load
```

**When to use**: Multiple topic consumption  
**Benefit**: Better balance across topics

### 3. Sticky Assignment

**Algorithm**: Minimizes partition movement during rebalancing

```
Initial state: 3 consumers, 6 partitions

Consumer 1: P0, P1
Consumer 2: P2, P3
Consumer 3: P4, P5

Consumer 3 leaves (crashes)

Range/Round Robin would:
  → Reassign ALL partitions (expensive)

Sticky Assignment:
  → Only reassigns P4, P5 (minimal change)

Consumer 1: P0, P1, P4  ← Keeps P0, P1, gets P4
Consumer 2: P2, P3, P5  ← Keeps P2, P3, gets P5

✅ Minimizes disruption
✅ Preserves local state
✅ Faster rebalancing
```

**When to use**: Stateful consumers (Kafka Streams)  
**Benefit**: Reduces rebalancing impact

### 4. Cooperative Sticky (Incremental Rebalancing)

**Algorithm**: Sticky assignment + incremental rebalancing

**Traditional Rebalancing** (Stop-the-World):
```
Time: 0s
Consumer 1: Processing P0, P1
Consumer 2: Processing P2, P3

Consumer 3 joins

Time: 1s - STOP ALL PROCESSING
Consumer 1: Stops
Consumer 2: Stops

Time: 2s - Reassign
Consumer 1: Gets P0
Consumer 2: Gets P1
Consumer 3: Gets P2, P3

Time: 3s - Resume
All consumers restart

Downtime: 2-3 seconds ⚠️
```

**Cooperative Rebalancing** (Incremental):
```
Time: 0s
Consumer 1: Processing P0, P1
Consumer 2: Processing P2, P3

Consumer 3 joins

Time: 1s - Only affected partitions stop
Consumer 1: Keeps processing P0 ✅
Consumer 2: Keeps processing P2 ✅
  - P1 stops
  - P3 stops

Time: 2s - Reassign only moved partitions
Consumer 3: Gets P1, P3

Time: 3s - Resume moved partitions
Consumer 3: Starts processing

Downtime: Only for P1, P3 (~1s) ✅
Total throughput maintained: ~50% during rebalance
```

**When to use**: Production systems (default in newer versions)  
**Benefit**: Minimal disruption, faster rebalancing

### Configuration

```properties
# Spring Boot
spring.kafka.consumer.properties.partition.assignment.strategy=\
    org.apache.kafka.clients.consumer.CooperativeStickyAssignor

# Java
props.put(
    ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
    CooperativeStickyAssignor.class.getName()
);
```

---

## Consumer Rebalancing

### What is Rebalancing?

**Rebalancing** is the process of redistributing partitions among consumers when group membership changes.

### Rebalancing Triggers

```
┌─────────────────────────────────────────────────────────────┐
│                 REBALANCING TRIGGERS                         │
│                                                              │
│  1. Consumer joins group                                    │
│  2. Consumer leaves group (graceful shutdown)               │
│  3. Consumer crashes (missed heartbeats)                    │
│  4. New partitions added to topic                           │
│  5. Consumer takes too long to process (exceeds max.poll)   │
└─────────────────────────────────────────────────────────────┘
```

### Rebalancing Process

```
Step 1: Trigger Event
  - New consumer joins
  OR
  - Existing consumer heartbeat timeout

Step 2: Group Coordinator initiates rebalance
  → Sends "Rebalance in progress" to all consumers

Step 3: Consumers respond
  → Stop processing
  → Commit offsets (if auto-commit)
  → Revoke assigned partitions

Step 4: Partition Assignment
  Group Coordinator:
    - Collects consumer memberships
    - Runs assignment strategy
    - Calculates new assignments

Step 5: Consumers receive new assignments
  Consumer A ← Partitions [0, 2]
  Consumer B ← Partitions [1, 3]

Step 6: Consumers resume
  → Seek to last committed offsets
  → Start fetching and processing

Step 7: Complete
  → Group stable again
```

### Rebalancing Example

```
Initial State: 2 consumers, 4 partitions

Consumer Group: order-processors
┌──────────────────────────────────────┐
│ Consumer A: Partitions 0, 1          │
│ Consumer B: Partitions 2, 3          │
└──────────────────────────────────────┘

Event: Consumer C joins

Rebalancing:
T=0s:  Group Coordinator: "Rebalance starting"
T=1s:  Consumer A: Stops processing, revokes P0, P1
       Consumer B: Stops processing, revokes P2, P3
T=2s:  Group Coordinator: Calculates new assignment
         Using RangeAssignor:
           Consumer A: P0
           Consumer B: P1
           Consumer C: P2, P3
T=3s:  Consumers receive new assignments
T=4s:  All consumers resume processing

Rebalancing complete: 4 seconds downtime ⚠️
```

### Rebalancing Impact

**Stop-the-World (Traditional)**:
```
During rebalancing:
- ALL consumers stop processing
- No messages consumed
- Lag increases
- End-to-end latency spikes

Duration: 2-10 seconds (or more)
```

**Cooperative (Modern)**:
```
During rebalancing:
- Only affected partitions stop
- Other partitions continue processing
- Minimal lag increase
- Lower latency impact

Duration: 1-3 seconds for affected partitions
```

### Minimizing Rebalancing

```properties
# Increase session timeout (how long before considered dead)
session.timeout.ms=30000  # 30 seconds (default 10s)

# Increase heartbeat interval (but less than 1/3 of session timeout)
heartbeat.interval.ms=3000  # 3 seconds

# Increase max poll interval (how long consumer can process before poll)
max.poll.interval.ms=300000  # 5 minutes (default)

# Use cooperative sticky assignment
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor

# Process messages quickly (don't block poll loop)
max.poll.records=500  # Lower if processing is slow
```

### Rebalancing Callbacks

```java
consumer.subscribe(
    Collections.singletonList("orders"),
    new ConsumerRebalanceListener() {
        
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            // Called BEFORE rebalancing
            // Last chance to commit offsets
            log.info("Partitions revoked: {}", partitions);
            
            // Commit offsets manually
            consumer.commitSync();
            
            // Clean up resources for these partitions
            closeResources(partitions);
        }
        
        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            // Called AFTER rebalancing
            // Partitions now assigned to this consumer
            log.info("Partitions assigned: {}", partitions);
            
            // Initialize resources for new partitions
            initializeResources(partitions);
            
            // Optionally seek to specific offsets
            for (TopicPartition partition : partitions) {
                // Seek to beginning, end, or specific offset
                consumer.seek(partition, targetOffset);
            }
        }
    }
);
```

---

## Offset Management

### What are Offsets?

An **offset** is a unique identifier for a record within a partition. It represents the position of a consumer in a partition.

```
Partition 0:
┌────┬────┬────┬────┬────┬────┬────┬────┬────┐
│ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │ 7  │ 8  │ ...
└────┴────┴────┴────┴────┴────┴────┴────┴────┘
             ▲
             │
        Current offset: 2
        (consumer has read up to and including offset 2)
        Next read: offset 3
```

### Where Offsets Are Stored

Kafka stores consumer offsets in a special internal topic:

```
Topic: __consumer_offsets (50 partitions by default)

Records:
{
  "group": "order-processors",
  "topic": "orders",
  "partition": 0,
  "offset": 12345,
  "timestamp": 1710000000000
}

[Compacted topic - keeps latest offset per partition]
```

### Offset Commit Strategies

#### 1. Auto-Commit (Simplest)

```properties
enable.auto.commit=true
auto.commit.interval.ms=5000  # Commit every 5 seconds
```

**How it works**:
```
T=0s:  Consumer polls, gets messages 0-99
T=1s:  Consumer processing message 50
T=5s:  Auto-commit: Offset 100 committed ✅
T=6s:  Consumer crashes ❌

On restart:
  Consumer reads from offset 100
  Messages 51-99 lost! ❌
```

**Risk**: Message loss if consumer crashes between commit and completion

#### 2. Manual Commit - Synchronous

```java
consumer.subscribe(Collections.singletonList("orders"));

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    for (ConsumerRecord<String, String> record : records) {
        // Process message
        processOrder(record.value());
        
        // Commit after EACH message (safe but slow)
        consumer.commitSync();
    }
}
```

**Pros**: No message loss  
**Cons**: Very slow (commits for every message)

#### 3. Manual Commit - Batch

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    // Process all messages in batch
    for (ConsumerRecord<String, String> record : records) {
        processOrder(record.value());
    }
    
    // Commit once per batch
    consumer.commitSync();
}
```

**Pros**: Fast, no message loss if processing succeeds  
**Cons**: If crash during processing, entire batch re-processed (duplicates)

#### 4. Manual Commit - Asynchronous

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    for (ConsumerRecord<String, String> record : records) {
        processOrder(record.value());
    }
    
    // Non-blocking commit
    consumer.commitAsync((offsets, exception) -> {
        if (exception != null) {
            log.error("Commit failed", exception);
        }
    });
}
```

**Pros**: High throughput, non-blocking  
**Cons**: Risk of offset commit failing silently

#### 5. Manual Commit - Per Partition

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    for (TopicPartition partition : records.partitions()) {
        List<ConsumerRecord<String, String>> partitionRecords = 
            records.records(partition);
        
        for (ConsumerRecord<String, String> record : partitionRecords) {
            processOrder(record.value());
        }
        
        // Commit this partition's offset
        long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
        consumer.commitSync(
            Collections.singletonMap(
                partition,
                new OffsetAndMetadata(lastOffset + 1)
            )
        );
    }
}
```

**Pros**: Fine-grained control  
**Cons**: More complex code

### Spring Kafka Offset Management

```java
@KafkaListener(topics = "orders", groupId = "order-processors")
public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
    try {
        // Process message
        orderService.processOrder(record.value());
        
        // Manual acknowledgment
        ack.acknowledge();
        
    } catch (Exception e) {
        // Don't acknowledge - message will be redelivered
        log.error("Processing failed", e);
    }
}
```

**Configuration**:
```properties
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.listener.ack-mode=manual
```

---

## Summary

### Key Takeaways

1. **Consumer Groups** enable parallel processing and load balancing across multiple consumers

2. **Partition Assignment** strategies determine how partitions are distributed (Range, Round Robin, Sticky, Cooperative Sticky)

3. **Rebalancing** occurs when group membership changes - minimize with proper configuration

4. **Offset Management** is critical - use manual commits for guaranteed processing

5. **Cooperative rebalancing** significantly reduces downtime compared to traditional stop-the-world approach

---

## Interview Questions

**Q: Explain how consumer groups work in Kafka.**

**A**: A consumer group is a set of consumers that cooperate to consume topics. Key rules: (1) Each partition is consumed by exactly one consumer in a group, (2) A consumer can handle multiple partitions, (3) Different groups consume independently with separate offsets. This enables parallel processing and load balancing. If you have 4 partitions and 4 consumers in a group, each consumer gets 1 partition for optimal parallelism.

**Q: What happens during a consumer rebalance?**

**A**: Rebalancing redistributes partitions when membership changes. Process: (1) Group coordinator initiates rebalance, (2) Consumers stop processing and revoke partitions, (3) Coordinator calculates new assignments using partition assignment strategy, (4) Consumers receive new assignments, (5) Consumers seek to last committed offsets and resume. Traditional rebalancing stops all consumers (2-10 seconds downtime). Cooperative rebalancing only affects moved partitions (1-3 seconds, minimal impact).

**Q: What's the difference between auto-commit and manual commit?**

**A**: 
**Auto-commit**: Offsets committed automatically every `auto.commit.interval.ms` (default 5s). Simple but risky - if consumer crashes between commit and completing processing, messages lost.

**Manual commit**: Application controls when to commit. Can commit after each message (slow but safe) or after batch (faster but duplicates on crash). Production recommendation: manual commit with idempotent processing. Spring Kafka example: use `Acknowledgment.acknowledge()` after successful processing.

**Q: How many consumers should you have in a consumer group?**

**A**: Optimal: Number of consumers ≤ Number of partitions. Having more consumers than partitions wastes resources (excess consumers sit idle). Having fewer consumers than partitions means some consumers handle multiple partitions. For maximum parallelism: consumers = partitions. Example: 10 partitions → use up to 10 consumers for best performance.

---

**Continue to**: [Consumers Part 2 - Advanced Patterns](./02-consumers-advanced-patterns.md)

---

**© 2025 Kafka Deep Learning Knowledge Base**

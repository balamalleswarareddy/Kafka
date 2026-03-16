# Kafka Consumer Groups In-Depth

## Table of Contents
1. [Introduction](#introduction)
2. [Group Management Protocol](#group-management-protocol)
3. [Consumer Heartbeats](#consumer-heartbeats)
4. [Partition Assignment in Detail](#partition-assignment-in-detail)
5. [Consumer Group Scaling](#consumer-group-scaling)
6. [Multi-Subscription Patterns](#multi-subscription-patterns)
7. [Consumer Lag Deep Dive](#consumer-lag-deep-dive)
8. [Group Reset and Offset Management](#group-reset-and-offset-management)
9. [Spring Boot Multi-Group Config](#spring-boot-multi-group-config)
10. [Common Mistakes](#common-mistakes)
11. [Interview Questions](#interview-questions)

---

## Introduction

This document goes deeper into consumer group mechanics, building on the architectural foundations covered previously. We focus on the practical aspects of managing consumer groups in production.

---

## Group Management Protocol

### JoinGroup Request Details

```
JoinGroup Request (from consumer to coordinator):
┌──────────────────────────────────────────────────────┐
│ Fields:                                               │
│  group_id: "order-processing-group"                   │
│  session_timeout_ms: 45000                            │
│  rebalance_timeout_ms: 300000                         │
│  member_id: "" (first join) or "consumer-1-uuid"      │
│  group_instance_id: "instance-1" (if static)          │
│  protocol_type: "consumer"                            │
│  protocols: [                                         │
│    {name: "cooperative-sticky", metadata: {...}}       │
│    {name: "range", metadata: {...}}                   │
│  ]                                                    │
└──────────────────────────────────────────────────────┘
```

### SyncGroup Process

```
SyncGroup Flow:

Group Leader (Consumer-1):
  - Receives all member subscriptions in JoinResponse
  - Runs partition assignment algorithm
  - Sends SyncGroup with assignment map

Coordinator:
  - Receives assignments from leader
  - Distributes to each member

┌──────────────┐       ┌─────────────┐      ┌──────────────┐
│ Consumer-1   │       │ Coordinator │      │ Consumer-2   │
│ (Leader)     │       │             │      │ (Follower)   │
│              │       │             │      │              │
│ SyncGroup────┼──────►│ Store       │      │              │
│ {assignments}│       │ assignments │      │              │
│              │       │             │◄─────┼─SyncGroup    │
│              │       │             │      │ {empty}      │
│◄─────────────┼───────┼─Response    │      │              │
│ {my_assign}  │       │             │──────┼─►Response    │
│              │       │             │      │ {my_assign}  │
└──────────────┘       └─────────────┘      └──────────────┘
```

---

## Consumer Heartbeats

### Heartbeat Mechanism

```
Heartbeat Configuration:
┌──────────────────────────────────────────────────────┐
│                                                       │
│  heartbeat.interval.ms = 3000 (default)               │
│  └── How often the consumer sends heartbeats          │
│      to the coordinator                               │
│                                                       │
│  session.timeout.ms = 45000 (default)                 │
│  └── If no heartbeat received within this time,       │
│      consumer is considered dead                      │
│                                                       │
│  Relationship:                                        │
│  heartbeat.interval.ms should be                      │
│  <= session.timeout.ms / 3                            │
│  (gives at least 3 chances before timeout)            │
│                                                       │
│  Heartbeat Thread (separate from poll thread):        │
│  while (running) {                                    │
│    sendHeartbeat();  // Background thread              │
│    sleep(heartbeat.interval.ms);                      │
│  }                                                    │
│                                                       │
│  max.poll.interval.ms = 300000 (5 min default)        │
│  └── Maximum time between poll() calls                │
│      If exceeded, consumer is kicked out              │
│      This detects "stuck" consumers                   │
│                                                       │
└──────────────────────────────────────────────────────┘
```

```
Heartbeat vs Poll Timeout:

Heartbeat Thread:
  ├─♥─┤─♥─┤─♥─┤─♥─┤─♥─┤─♥─┤─♥─┤─♥─┤─♥─┤─♥─┤
  0   3   6   9  12  15  18  21  24  27  30 seconds

Poll Thread:
  ├──────poll()──────┤──process 50 records──┤──poll()──┤
  0                  10                     40         42

Scenario A: Consumer processing is slow (taking 40 seconds)
  - Heartbeats still being sent every 3s ✓
  - session.timeout.ms (45s) NOT exceeded ✓
  - max.poll.interval.ms (300s) NOT exceeded ✓
  - Consumer stays in group ✓

Scenario B: Processing takes 6 minutes
  - Heartbeats still being sent every 3s ✓
  - session.timeout.ms (45s) NOT exceeded ✓
  - max.poll.interval.ms (300s) EXCEEDED ✗
  - Consumer KICKED from group → rebalance!
```

---

## Partition Assignment in Detail

### Assignment Strategy Comparison

```
Topic: orders (6 partitions), payments (4 partitions)
Consumers: C1, C2, C3

RangeAssignor:
  orders:   C1=[P0,P1], C2=[P2,P3], C3=[P4,P5]
  payments: C1=[P0,P1], C2=[P2], C3=[P3]
  Total:    C1=4, C2=3, C3=3  (slightly uneven)

RoundRobinAssignor:
  All partitions sorted: [oP0,oP1,oP2,oP3,oP4,oP5,pP0,pP1,pP2,pP3]
  C1=[oP0,oP3,pP0,pP3], C2=[oP1,oP4,pP1], C3=[oP2,oP5,pP2]
  Total: C1=4, C2=3, C3=3  (even, but assignments shuffled)

CooperativeStickyAssignor:
  Similar to RoundRobin but during rebalance:
  - Only reassigns partitions that MUST move
  - Keeps existing assignments stable
  - Non-affected partitions continue processing
```

---

## Consumer Group Scaling

### Scaling Up

```
Auto-scaling consumer group based on lag:

Step 1: Monitor consumer lag
  Current lag: 50,000 messages (growing)
  Current consumers: 3
  Partitions: 12

Step 2: Scale up consumers
  Add 3 more consumers (total: 6)
  → Rebalance occurs
  → Each consumer gets 2 partitions instead of 4
  → Lag starts decreasing

Step 3: Lag cleared, scale down
  Remove 3 consumers (total: 3)
  → Rebalance occurs
  → Each consumer gets 4 partitions again
```

### Kubernetes HPA for Consumer Scaling

```yaml
# HPA based on consumer lag (using KEDA)
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: order-consumer
spec:
  scaleTargetRef:
    name: order-consumer-deployment
  minReplicaCount: 1
  maxReplicaCount: 12    # Max = number of partitions
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: kafka:9092
        consumerGroup: order-processing-group
        topic: orders
        lagThreshold: "1000"  # Scale up when lag > 1000
```

---

## Multi-Subscription Patterns

### Pattern: Regex Subscription

```java
@KafkaListener(topicPattern = "order-events-.*", groupId = "order-group")
public void consumeAllOrderTopics(ConsumerRecord<String, Object> record) {
    // Matches: order-events-v1, order-events-v2, order-events-us, etc.
    log.info("Received from {}: {}", record.topic(), record.value());
}
```

### Pattern: Multiple Topics

```java
@KafkaListener(
    topics = {"orders", "payments", "shipments"},
    groupId = "order-lifecycle-group"
)
public void consumeMultipleTopics(
        ConsumerRecord<String, Object> record) {
    
    switch (record.topic()) {
        case "orders" -> handleOrder(record);
        case "payments" -> handlePayment(record);
        case "shipments" -> handleShipment(record);
    }
}
```

---

## Consumer Lag Deep Dive

### Calculating Lag

```
Consumer Lag per Partition:
  lag = log_end_offset - committed_offset

Total Group Lag:
  total_lag = sum(lag for each assigned partition)

Example:
  Partition 0: LEO=15000, committed=14500, lag=500
  Partition 1: LEO=12000, committed=11800, lag=200
  Partition 2: LEO=18000, committed=17000, lag=1000
  Total lag: 1700 messages

Lag Rate:
  If lag is growing: consumer is slower than producer
  If lag is stable: consumer is keeping up (with delay)
  If lag is shrinking: consumer is catching up
```

### CLI Monitoring

```bash
# Check consumer group lag
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-processing-group --describe

# Output:
# GROUP           TOPIC    PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG
# order-group     orders   0         14500          15000          500
# order-group     orders   1         11800          12000          200
# order-group     orders   2         17000          18000          1000
```

---

## Group Reset and Offset Management

### Reset Offsets via CLI

```bash
# Reset to earliest (reprocess all messages)
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-group --topic orders \
  --reset-offsets --to-earliest --execute

# Reset to latest (skip to end)
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-group --topic orders \
  --reset-offsets --to-latest --execute

# Reset to specific timestamp
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-group --topic orders \
  --reset-offsets --to-datetime 2025-01-15T00:00:00.000 --execute

# Reset to specific offset
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-group --topic orders:0 \
  --reset-offsets --to-offset 5000 --execute

# Shift by N (forward or backward)
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-group --topic orders \
  --reset-offsets --shift-by -1000 --execute
```

---

## Spring Boot Multi-Group Config

```java
@Configuration
public class MultiGroupConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            orderListenerFactory(ConsumerFactory<String, Object> cf) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(6);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            analyticsListenerFactory(ConsumerFactory<String, Object> cf) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(3);
        factory.setBatchListener(true);  // Batch processing for analytics
        return factory;
    }
}

@Component
public class MultiGroupConsumers {
    
    @KafkaListener(topics = "orders", groupId = "order-processing",
                   containerFactory = "orderListenerFactory")
    public void processOrders(ConsumerRecord<String, Order> record,
                              Acknowledgment ack) {
        orderService.process(record.value());
        ack.acknowledge();
    }
    
    @KafkaListener(topics = "orders", groupId = "order-analytics",
                   containerFactory = "analyticsListenerFactory")
    public void analyzeOrders(List<ConsumerRecord<String, Order>> records) {
        // Batch analytics processing
        analyticsService.processBatch(
            records.stream().map(ConsumerRecord::value).toList());
    }
}
```

---

## Common Mistakes

### Mistake 1: Not Monitoring Consumer Lag

```
# BAD: No lag monitoring
# Lag silently grows, messages pile up, consumers fall behind
# Eventually: out-of-retention data loss or OOM

# GOOD: Set up lag monitoring and alerting
# Alert if lag > threshold (e.g., > 10,000 messages)
# Alert if lag is growing for > 5 minutes
```

### Mistake 2: Too Many Consumer Groups

```
# BAD: Creating new group for each feature
group-1: order-processing
group-2: order-validation
group-3: order-enrichment
group-4: order-notification
# 4 groups all consuming same topic = 4x bandwidth

# GOOD: Use single group with routing logic
# Or use Kafka Streams for processing pipeline
```

---

## Interview Questions

### Q1: How does consumer group coordination work internally?

**Answer:**
The Group Coordinator (a specific broker) manages the group. When a consumer joins, it sends a JoinGroup request to the coordinator. The coordinator waits for all members, then designates one as the "leader." The leader receives all member subscriptions and computes the partition assignment using the configured strategy. The leader sends this assignment via SyncGroup to the coordinator, which distributes it to all members. Heartbeats maintain liveness detection.

### Q2: How would you handle a consumer group falling behind (increasing lag)?

**Answer:**
First, diagnose the cause: slow processing, insufficient consumers, or producer spike. Solutions: (1) Scale up consumers up to the partition count; (2) Increase `max.poll.records` to process larger batches; (3) Optimize processing logic (caching, batch DB operations); (4) If partitions are the bottleneck, increase partition count (carefully, as it affects key routing); (5) Use Kubernetes KEDA for auto-scaling based on lag.

### Q3: What's the difference between session.timeout.ms and max.poll.interval.ms?

**Answer:**
`session.timeout.ms` detects network/crash failures via heartbeat timeout (background thread). `max.poll.interval.ms` detects stuck/slow consumers by measuring the time between consecutive `poll()` calls. A consumer can have healthy heartbeats but exceed `max.poll.interval.ms` if processing takes too long, resulting in being kicked from the group. Both triggers cause a rebalance.

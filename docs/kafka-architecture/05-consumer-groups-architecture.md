# Consumer Groups Architecture - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [What are Consumer Groups?](#what-are-consumer-groups)
3. [Group Coordinator](#group-coordinator)
4. [Partition Assignment Strategies](#partition-assignment-strategies)
5. [Rebalancing Protocol](#rebalancing-protocol)
6. [Static Group Membership](#static-group-membership)
7. [Cooperative Rebalancing](#cooperative-rebalancing)
8. [Consumer Group States](#consumer-group-states)
9. [__consumer_offsets Topic](#consumer_offsets-topic)
10. [Production Scenarios](#production-scenarios)
11. [Spring Boot Consumer Groups](#spring-boot-consumer-groups)
12. [Common Mistakes](#common-mistakes)
13. [Performance Considerations](#performance-considerations)
14. [Interview Questions](#interview-questions)

---

## Introduction

Consumer Groups are Kafka's mechanism for parallel consumption and fault-tolerant message processing. They enable multiple consumers to share the workload of reading from a topic while ensuring each message is processed by exactly one consumer in the group.

### Learning Objectives
- Understand consumer group internals and coordination
- Master partition assignment strategies
- Learn about rebalancing and its impact
- Implement efficient consumer groups in Spring Boot
- Avoid common pitfalls in production

---

## What are Consumer Groups?

### The Core Concept

```
Topic: orders (6 partitions)

Consumer Group: order-processing-group

┌──────────────────────────────────────────────────────────┐
│                                                           │
│  ┌───┐ ┌───┐ ┌───┐ ┌───┐ ┌───┐ ┌───┐                  │
│  │P0 │ │P1 │ │P2 │ │P3 │ │P4 │ │P5 │  Topic Partitions │
│  └─┬─┘ └─┬─┘ └─┬─┘ └─┬─┘ └─┬─┘ └─┬─┘                  │
│    │      │      │      │      │      │                   │
│    ▼      ▼      │      ▼      ▼      │                   │
│  ┌──────────┐    │   ┌──────────┐     │                   │
│  │Consumer 1│    │   │Consumer 2│     │                   │
│  │ P0, P1   │    │   │ P3, P4   │     │                   │
│  └──────────┘    │   └──────────┘     │                   │
│                  ▼                     ▼                   │
│               ┌──────────┐                                │
│               │Consumer 3│                                │
│               │ P2, P5   │                                │
│               └──────────┘                                │
│                                                           │
│  3 consumers share 6 partitions = 2 partitions each       │
└──────────────────────────────────────────────────────────┘
```

### Key Rules

```
Consumer Group Rules:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Rule 1: Each partition is assigned to EXACTLY ONE        │
│          consumer within a group                          │
│                                                           │
│  Rule 2: A consumer can be assigned MULTIPLE partitions   │
│                                                           │
│  Rule 3: If consumers > partitions, some consumers        │
│          are IDLE (they receive no messages)               │
│                                                           │
│  Rule 4: Different groups are independent - each group    │
│          gets ALL messages (pub/sub model)                 │
│                                                           │
│  Rule 5: Consumer failure triggers rebalancing            │
│          (partitions reassigned to remaining consumers)    │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

### Scaling Scenarios

```
Scenario: Topic with 6 partitions

1 Consumer in Group:
  Consumer-1: [P0, P1, P2, P3, P4, P5]  ← All partitions

3 Consumers in Group:
  Consumer-1: [P0, P1]
  Consumer-2: [P2, P3]
  Consumer-3: [P4, P5]  ← Evenly distributed

6 Consumers in Group:
  Consumer-1: [P0]
  Consumer-2: [P1]
  Consumer-3: [P2]
  Consumer-4: [P3]
  Consumer-5: [P4]
  Consumer-6: [P5]  ← Maximum parallelism

8 Consumers in Group:
  Consumer-1: [P0]
  Consumer-2: [P1]
  Consumer-3: [P2]
  Consumer-4: [P3]
  Consumer-5: [P4]
  Consumer-6: [P5]
  Consumer-7: []    ← IDLE! No partitions
  Consumer-8: []    ← IDLE! No partitions
```

---

## Group Coordinator

### What is the Group Coordinator?

The Group Coordinator is a specific broker responsible for managing a particular consumer group.

```
How Group Coordinator is determined:
┌─────────────────────────────────────────────────────────┐
│                                                          │
│  Step 1: Hash the group.id                               │
│  partition = hash(group.id) % __consumer_offsets.partitions│
│  (default 50 partitions)                                 │
│                                                          │
│  Step 2: Find the leader of that partition                │
│  The broker hosting the leader of that                   │
│  __consumer_offsets partition IS the coordinator          │
│                                                          │
│  Example:                                                │
│  hash("order-processing-group") % 50 = 23                │
│  Leader of __consumer_offsets-23 = Broker 1              │
│  Broker 1 is the coordinator for this group              │
│                                                          │
└─────────────────────────────────────────────────────────┘
```

### Coordinator Responsibilities

```
┌──────────────────────────────────────────────────────┐
│            GROUP COORDINATOR                          │
│                                                       │
│  1. Manage group membership                           │
│     - Handle JoinGroup requests                       │
│     - Detect consumer failures (heartbeat timeouts)   │
│                                                       │
│  2. Facilitate rebalancing                            │
│     - Coordinate JoinGroup / SyncGroup protocol       │
│     - Select group leader (first consumer to join)    │
│                                                       │
│  3. Store committed offsets                           │
│     - Write to __consumer_offsets topic               │
│     - Serve OffsetFetch requests                      │
│                                                       │
│  4. Monitor consumer liveness                         │
│     - Track heartbeats                                │
│     - session.timeout.ms (default 45s)                │
│     - Kick out dead consumers                         │
│                                                       │
└──────────────────────────────────────────────────────┘
```

---

## Partition Assignment Strategies

### RangeAssignor (Default)

```
RangeAssignor: Assigns partitions per-topic in ranges

Topic: orders (6 partitions), 3 consumers
  Partitions per consumer = 6/3 = 2
  Consumer-1: [P0, P1]
  Consumer-2: [P2, P3]
  Consumer-3: [P4, P5]

Problem with multiple topics:
Topic: orders (3 partitions), payments (3 partitions), 2 consumers
  orders:   Consumer-1: [P0, P1], Consumer-2: [P2]
  payments: Consumer-1: [P0, P1], Consumer-2: [P2]
  
  Consumer-1 gets 4 partitions, Consumer-2 gets 2 (uneven!)
```

### RoundRobinAssignor

```
RoundRobinAssignor: Assigns partitions round-robin across all topics

Topic: orders (3 partitions), payments (3 partitions), 2 consumers
  All partitions: [orders-P0, orders-P1, orders-P2, payments-P0, payments-P1, payments-P2]
  
  Consumer-1: [orders-P0, orders-P2, payments-P1]  (3 partitions)
  Consumer-2: [orders-P1, payments-P0, payments-P2] (3 partitions)
  
  Even distribution!
```

### StickyAssignor

```
StickyAssignor: Like RoundRobin but tries to keep assignments stable during rebalance

Before rebalance (3 consumers):
  Consumer-1: [P0, P1]
  Consumer-2: [P2, P3]
  Consumer-3: [P4, P5]

Consumer-3 leaves:

RoundRobin would reassign EVERYTHING:
  Consumer-1: [P0, P2, P4]  ← P2 moved from Consumer-2
  Consumer-2: [P1, P3, P5]  ← P1 moved from Consumer-1

Sticky minimizes movement:
  Consumer-1: [P0, P1, P4]  ← Only P4 added
  Consumer-2: [P2, P3, P5]  ← Only P5 added
  
  Much fewer partitions moved!
```

### CooperativeStickyAssignor (Recommended)

```
CooperativeStickyAssignor: Incremental rebalancing

Eager Rebalancing (Range/RoundRobin):
  Step 1: ALL consumers revoke ALL partitions
  Step 2: ALL consumers rejoin
  Step 3: New assignment distributed
  *** Processing stops for ALL partitions ***

Cooperative Rebalancing:
  Step 1: Only affected partitions are revoked
  Step 2: Only those partitions are reassigned
  *** Other partitions continue processing ***
  
Before: Consumer-1 [P0,P1], Consumer-2 [P2,P3], Consumer-3 joins
  
Eager: All 4 partitions stop → reassign → restart
Cooperative: Only P1 revoked from C1 → P1 assigned to C3
  P0, P2, P3 continue processing uninterrupted!
```

### Configuration

```java
// Spring Boot configuration
@Configuration
public class ConsumerGroupConfig {
    
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092");
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "order-processing-group");
        
        // Use CooperativeStickyAssignor for minimal disruption
        config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
            CooperativeStickyAssignor.class.getName());
        
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

---

## Rebalancing Protocol

### JoinGroup / SyncGroup Protocol

```
Rebalance Flow (Eager Protocol):

Consumer-1           Coordinator          Consumer-2
    │                    │                     │
    │── JoinGroup ──────►│                     │
    │                    │◄──── JoinGroup ─────│
    │                    │                     │
    │   Coordinator waits for all members      │
    │   (max.poll.interval.ms timeout)         │
    │                    │                     │
    │◄── JoinResponse ──│                     │
    │   (you are leader) │── JoinResponse ────►│
    │                    │   (you are follower) │
    │                    │                     │
    │   Leader computes  │                     │
    │   assignments      │                     │
    │                    │                     │
    │── SyncGroup ──────►│                     │
    │  (with assignments)│◄──── SyncGroup ─────│
    │                    │    (empty)           │
    │                    │                     │
    │◄── SyncResponse ──│── SyncResponse ────►│
    │  (your partitions) │  (your partitions)  │
    │                    │                     │
    │  Start consuming   │  Start consuming    │
```

### Rebalance Triggers

```
What triggers a rebalance?
┌──────────────────────────────────────────────────────┐
│                                                       │
│  1. Consumer joins the group                          │
│     (new instance starts)                             │
│                                                       │
│  2. Consumer leaves the group                         │
│     (graceful shutdown, consumer.close())             │
│                                                       │
│  3. Consumer is kicked out                            │
│     - No heartbeat for session.timeout.ms             │
│     - No poll() for max.poll.interval.ms              │
│                                                       │
│  4. Topic/partition changes                           │
│     - New partitions added to subscribed topic        │
│     - Topic is deleted                                │
│                                                       │
│  5. Group coordinator failover                        │
│     - Coordinator broker crashes                      │
│                                                       │
└──────────────────────────────────────────────────────┘
```

---

## Static Group Membership

### The Problem with Dynamic Membership

```
Dynamic Membership Problem:

Consumer restarts (e.g., rolling deployment):
  t=0:   Consumer-1 stops → Rebalance!
  t=30s: Rebalance completes → partitions redistributed
  t=35s: Consumer-1 starts again → Rebalance AGAIN!
  t=60s: Second rebalance completes
  
  Result: ~60 seconds of disrupted processing for a simple restart
```

### Static Membership Solution

```
Static Membership:
  Each consumer has a persistent group.instance.id

  Consumer-1 stops (has instance.id="instance-1"):
  t=0:   Consumer-1 stops
         Coordinator waits session.timeout.ms (e.g., 300s)
         NO rebalance yet!
  
  t=35s: Consumer-1 restarts with same instance.id
         Coordinator recognizes it → NO rebalance
         Consumer-1 gets same partitions back immediately
  
  Result: Zero rebalances for a restart < session.timeout.ms
```

### Configuration

```yaml
# application.yml
spring:
  kafka:
    consumer:
      group-id: order-processing-group
      properties:
        group.instance.id: ${HOSTNAME}  # Unique per instance
        session.timeout.ms: 300000      # 5 minutes for rolling deploys
```

```java
@Configuration
public class StaticMembershipConfig {
    
    @Value("${HOSTNAME:consumer-default}")
    private String hostname;
    
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092");
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "order-processing-group");
        config.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, hostname);
        config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 300000);
        config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
            CooperativeStickyAssignor.class.getName());
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

---

## Cooperative Rebalancing

### Eager vs Cooperative Protocol

```
Eager Rebalance (Stop-the-World):
┌──────────────────────────────────────────────┐
│ t=0:  All consumers REVOKE all partitions    │
│       Processing: STOPPED for ALL partitions │
│                                              │
│ t=1:  JoinGroup phase                        │
│       Processing: STOPPED                    │
│                                              │
│ t=2:  SyncGroup phase - new assignment       │
│       Processing: STOPPED                    │
│                                              │
│ t=3:  All consumers resume                   │
│       Processing: RESUMED                    │
│                                              │
│ Total downtime: t=0 to t=3 (full stop)       │
└──────────────────────────────────────────────┘

Cooperative Rebalance (Incremental):
┌──────────────────────────────────────────────┐
│ t=0:  First rebalance: identify what moves   │
│       Only affected partitions revoked       │
│       Other partitions: STILL PROCESSING     │
│                                              │
│ t=1:  Second rebalance: assign revoked parts │
│       Only moved partitions rejoin           │
│       Other partitions: STILL PROCESSING     │
│                                              │
│ Total downtime: Only for moved partitions    │
│ Most partitions: ZERO downtime               │
└──────────────────────────────────────────────┘
```

---

## Consumer Group States

```
Consumer Group State Machine:

┌──────────┐  Members join  ┌──────────────────┐
│  Empty   │──────────────►│ PreparingRebalance│
│          │◄──────────────│                   │
└──────────┘  All leave     └────────┬─────────┘
                                     │
                               All members
                               join
                                     │
                                     ▼
                            ┌─────────────────┐
                            │ CompletingRebalance│
                            └────────┬────────┘
                                     │
                              Sync completes
                                     │
                                     ▼
┌──────────┐               ┌──────────────────┐
│   Dead   │◄──────────────│     Stable       │
│          │  Group expires │                   │
└──────────┘  or deleted    └──────────────────┘

States:
- Empty: No active members
- PreparingRebalance: Waiting for all members to join
- CompletingRebalance: Leader computing assignment
- Stable: Normal operation, consuming messages
- Dead: Group removed (offsets expired or admin deletion)
```

---

## __consumer_offsets Topic

### Internal Offset Storage

```
__consumer_offsets topic:
┌──────────────────────────────────────────────────────┐
│ Internal topic with 50 partitions (default)           │
│ replication.factor=3                                  │
│ cleanup.policy=compact                                │
│                                                       │
│ Key: (group_id, topic, partition)                     │
│ Value: (offset, metadata, commit_timestamp)           │
│                                                       │
│ Example records:                                      │
│ Key: (order-group, orders, 0) → Value: (offset=1523) │
│ Key: (order-group, orders, 1) → Value: (offset=892)  │
│ Key: (order-group, orders, 2) → Value: (offset=2041) │
│                                                       │
│ Also stores group metadata (assignments, leader, etc.)│
└──────────────────────────────────────────────────────┘
```

---

## Production Scenarios

### Scenario: Rolling Deployment

```java
// Strategy for zero-downtime deployment with consumer groups
@Configuration
public class RollingDeployConfig {
    
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "order-processing");
        
        // Static membership to avoid rebalance during restart
        config.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, 
            System.getenv("HOSTNAME"));
        
        // Cooperative rebalancing for minimal disruption
        config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
            CooperativeStickyAssignor.class.getName());
        
        // Longer session timeout for deployment window
        config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 300000);
        
        // Heartbeat every 10 seconds
        config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10000);
        
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

### Scenario: Multiple Consumer Groups on Same Topic

```
Topic: orders

Group: order-processing    Group: order-analytics    Group: order-audit
┌─────────────────────┐   ┌──────────────────────┐  ┌──────────────────┐
│ Consumer-1: [P0,P1] │   │ Consumer-1: [P0,P1,  │  │ Consumer-1: [P0, │
│ Consumer-2: [P2,P3] │   │             P2,P3,   │  │  P1,P2,P3,P4,P5]│
│ Consumer-3: [P4,P5] │   │             P4,P5]   │  └──────────────────┘
└─────────────────────┘   └──────────────────────┘
  3 consumers              1 consumer               1 consumer
  (high throughput)         (analytics pipeline)     (audit log)

All 3 groups independently receive ALL messages!
```

---

## Spring Boot Consumer Groups

```java
@Component
public class OrderConsumer {

    // Simple consumer group listener
    @KafkaListener(
        topics = "orders",
        groupId = "order-processing-group",
        concurrency = "3"  // 3 consumer threads
    )
    public void processOrder(
            @Payload Order order,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        log.info("Processing order {} from partition {} offset {}",
            order.getId(), partition, offset);
        orderService.process(order);
    }

    // Consumer with manual acknowledgment
    @KafkaListener(
        topics = "payments",
        groupId = "payment-processing-group",
        containerFactory = "manualAckListenerFactory"
    )
    public void processPayment(
            ConsumerRecord<String, Payment> record,
            Acknowledgment ack) {
        try {
            paymentService.process(record.value());
            ack.acknowledge();  // Commit offset only on success
        } catch (Exception e) {
            log.error("Payment processing failed", e);
            // Don't ack - message will be redelivered
        }
    }
}

@Configuration
public class ConsumerGroupSpringConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> 
            manualAckListenerFactory(ConsumerFactory<String, Object> cf) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(3);
        factory.getContainerProperties()
            .setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
```

---

## Common Mistakes

### Mistake 1: More Consumers Than Partitions

```
# BAD: 10 consumers for 6 partitions (4 are idle)
concurrency = "10"

# GOOD: Match or fewer consumers than partitions
concurrency = "6"   # Maximum parallelism
concurrency = "3"   # Each consumer handles 2 partitions
```

### Mistake 2: Long Processing Time Without Heartbeat

```java
// BAD: Processing takes longer than max.poll.interval.ms
@KafkaListener(topics = "orders")
public void process(Order order) {
    externalApi.call(order);  // Takes 10 minutes!
    // Consumer gets kicked from group → rebalance!
}

// GOOD: Increase max.poll.interval.ms or reduce batch size
// Option A: Increase timeout
props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600000); // 10 min

// Option B: Reduce batch size
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10); // Process fewer at a time
```

### Mistake 3: Using Same group.id for Different Applications

```
# BAD: Two different services with same group ID
Service A: group.id = "my-group" (processes orders)
Service B: group.id = "my-group" (processes analytics)
→ They share partitions! Each message goes to only one service!

# GOOD: Unique group IDs per logical application
Service A: group.id = "order-processing-service"
Service B: group.id = "analytics-service"
→ Both receive ALL messages independently
```

### Mistake 4: Not Using Cooperative Rebalancing

```java
// BAD: Default eager rebalancing (stop-the-world)
// No partition.assignment.strategy configured

// GOOD: Use cooperative sticky
config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
    CooperativeStickyAssignor.class.getName());
```

---

## Performance Considerations

### Rebalance Impact

```
Rebalance Cost:
┌──────────────────────────────────────────────────────┐
│ Factor                     │ Impact                   │
│───────────────────────────│─────────────────────────│
│ Number of partitions       │ More = longer rebalance  │
│ Number of consumers        │ More = longer join phase │
│ Assignment strategy        │ Cooperative < Eager      │
│ Static membership          │ Avoids unnecessary ones  │
│ session.timeout.ms         │ Faster detection = more  │
│                            │ false positives           │
│ max.poll.interval.ms       │ Too low = constant kicks │
└──────────────────────────────────────────────────────┘

Reducing rebalance impact:
1. Use CooperativeStickyAssignor
2. Use static group membership
3. Tune session.timeout.ms (45s default, increase for slow consumers)
4. Tune max.poll.interval.ms (5min default, increase for slow processing)
5. Use max.poll.records to control batch size
```

---

## Interview Questions

### Q1: What happens when a consumer in a group fails?

**Answer:**
When a consumer fails, the Group Coordinator detects the failure through missed heartbeats (after `session.timeout.ms`, default 45s). The coordinator then initiates a rebalance: all remaining consumers in the group stop processing (with eager protocol) or only affected partitions stop (with cooperative protocol). The failed consumer's partitions are reassigned to remaining consumers. Messages from the failed consumer's partitions are reprocessed from the last committed offset, which means some messages might be processed again (at-least-once semantics).

### Q2: Explain the difference between session.timeout.ms and max.poll.interval.ms.

**Answer:**
- `session.timeout.ms` (default 45s): How long the coordinator waits without a heartbeat before considering a consumer dead. Heartbeats are sent by a background thread.
- `max.poll.interval.ms` (default 5 min): Maximum time between `poll()` calls. If a consumer takes too long processing a batch, the coordinator assumes it's stuck and kicks it out. This happens even if heartbeats are being sent.
- They serve different purposes: `session.timeout.ms` detects network/crash failures; `max.poll.interval.ms` detects processing hangs.

### Q3: Why would you use static group membership?

**Answer:**
Static group membership (via `group.instance.id`) prevents unnecessary rebalances during planned operations like rolling deployments or transient restarts. Without it, every consumer restart triggers two rebalances (leave + join). With static membership, the coordinator keeps the member's assignment reserved for `session.timeout.ms` duration. If the consumer restarts with the same instance ID within that window, it gets the same partitions back with zero rebalancing.

### Q4: Can different consumer groups read from the same topic?

**Answer:**
Yes, this is a fundamental Kafka design principle. Each consumer group maintains its own set of offsets and receives every message independently. This enables the publish-subscribe pattern where multiple applications (analytics, processing, auditing) can each consume the full stream of messages from the same topic without interfering with each other.

### Q5: What is the maximum parallelism for a consumer group?

**Answer:**
The maximum parallelism equals the number of partitions in the topic. If a topic has 12 partitions, at most 12 consumers in the same group can be active simultaneously (each handling one partition). Additional consumers beyond the partition count will sit idle. To increase parallelism, increase the partition count of the topic (note: this can only be increased, not decreased).

---

## Best Practices Summary

```
Consumer Group Production Checklist:
┌──────────────────────────────────────────────────────┐
│ [ ] Use CooperativeStickyAssignor                     │
│ [ ] Enable static group membership for K8s/containers │
│ [ ] Set unique group.id per logical application       │
│ [ ] Match concurrency to partition count              │
│ [ ] Tune max.poll.interval.ms for processing time     │
│ [ ] Tune max.poll.records for batch processing        │
│ [ ] Monitor consumer group lag                        │
│ [ ] Monitor rebalance frequency and duration          │
│ [ ] Plan partition count for expected parallelism     │
│ [ ] Test rebalance scenarios before production        │
│ [ ] Use manual offset commit for at-least-once        │
│ [ ] Implement idempotent processing                   │
└──────────────────────────────────────────────────────┘
```

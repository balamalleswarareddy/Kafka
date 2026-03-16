# Kafka Replication and Fault Tolerance - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [Why Replication Matters](#why-replication-matters)
3. [Replication Architecture](#replication-architecture)
4. [Leader and Follower Replicas](#leader-and-follower-replicas)
5. [In-Sync Replicas (ISR)](#in-sync-replicas-isr)
6. [Replication Protocol](#replication-protocol)
7. [High Watermark and Log End Offset](#high-watermark-and-log-end-offset)
8. [Leader Epoch](#leader-epoch)
9. [Unclean Leader Election](#unclean-leader-election)
10. [Failure Scenarios and Recovery](#failure-scenarios-and-recovery)
11. [Rack-Aware Replication](#rack-aware-replication)
12. [Configuration Deep Dive](#configuration-deep-dive)
13. [Spring Boot Replication Settings](#spring-boot-replication-settings)
14. [Common Mistakes](#common-mistakes)
15. [Performance Considerations](#performance-considerations)
16. [Interview Questions](#interview-questions)

---

## Introduction

Kafka's replication mechanism is the foundation of its fault tolerance and durability guarantees. Every partition can have multiple replicas spread across different brokers, ensuring that data survives broker failures without any message loss.

### Learning Objectives
- Understand how Kafka replicates data across brokers
- Master the ISR mechanism and its implications
- Learn about High Watermark and Log End Offset
- Handle various failure scenarios in production
- Configure replication for optimal durability and performance

---

## Why Replication Matters

### The Problem Without Replication

```
Without Replication:
┌──────────┐
│ Broker 0 │  ◄── Single copy of Partition 0
│ [P0]     │
└──────────┘
     │
     ✗ Broker 0 crashes
     │
     ▼
  DATA LOST!  All messages in P0 are gone.
  Producers can't write to P0.
  Consumers can't read from P0.
```

### With Replication

```
With Replication (factor=3):
┌──────────┐   ┌──────────┐   ┌──────────┐
│ Broker 0 │   │ Broker 1 │   │ Broker 2 │
│ [P0-L]   │   │ [P0-F]   │   │ [P0-F]   │
└──────────┘   └──────────┘   └──────────┘
     │
     ✗ Broker 0 crashes
     │
     ▼
┌──────────┐   ┌──────────┐
│ Broker 1 │   │ Broker 2 │
│ [P0-L]   │   │ [P0-F]   │  ◄── Broker 1 becomes new leader
└──────────┘   └──────────┘      No data loss!
```

---

## Replication Architecture

### Partition Replica Distribution

```
Topic: orders (3 partitions, replication-factor=3, 3 brokers)

┌─────────────────────────────────────────────────────────┐
│                                                          │
│  Broker 0          Broker 1          Broker 2            │
│  ┌──────────┐     ┌──────────┐     ┌──────────┐        │
│  │ P0 (L)   │     │ P0 (F)   │     │ P0 (F)   │        │
│  │ P1 (F)   │     │ P1 (L)   │     │ P1 (F)   │        │
│  │ P2 (F)   │     │ P2 (F)   │     │ P2 (L)   │        │
│  └──────────┘     └──────────┘     └──────────┘        │
│                                                          │
│  Leader Distribution:                                    │
│  - P0 Leader: Broker 0                                   │
│  - P1 Leader: Broker 1                                   │
│  - P2 Leader: Broker 2                                   │
│                                                          │
│  Balanced: Each broker is leader for exactly 1 partition │
└─────────────────────────────────────────────────────────┘
```

### Preferred Leader

Kafka assigns a **preferred leader** for each partition during topic creation. This ensures even distribution of leaders across brokers.

```java
// Check partition details using AdminClient
try (AdminClient admin = AdminClient.create(props)) {
    DescribeTopicsResult result = admin.describeTopics(List.of("orders"));
    TopicDescription desc = result.topicNameValues().get("orders").get();

    for (TopicPartitionInfo partition : desc.partitions()) {
        System.out.printf("Partition %d: Leader=%d, Replicas=%s, ISR=%s%n",
            partition.partition(),
            partition.leader().id(),
            partition.replicas().stream().map(Node::id).toList(),
            partition.isr().stream().map(Node::id).toList()
        );
    }
}
// Output:
// Partition 0: Leader=0, Replicas=[0, 1, 2], ISR=[0, 1, 2]
// Partition 1: Leader=1, Replicas=[1, 2, 0], ISR=[1, 2, 0]
// Partition 2: Leader=2, Replicas=[2, 0, 1], ISR=[2, 0, 1]
```

---

## Leader and Follower Replicas

### Leader Responsibilities

```
┌──────────────────────────────────────────────┐
│             LEADER REPLICA                    │
│                                               │
│  Handles ALL:                                 │
│  ├── Producer writes (append to log)          │
│  ├── Consumer reads (serve fetch requests)    │
│  ├── Follower replication (serve fetch)       │
│  └── ISR tracking (which followers are caught │
│       up)                                     │
│                                               │
│  Maintains:                                   │
│  ├── Log End Offset (LEO)                     │
│  ├── High Watermark (HW)                      │
│  └── ISR list                                 │
└──────────────────────────────────────────────┘
```

### Follower Responsibilities

```
┌──────────────────────────────────────────────┐
│           FOLLOWER REPLICA                    │
│                                               │
│  Continuously:                                │
│  ├── Sends Fetch requests to leader           │
│  ├── Appends received records to local log    │
│  ├── Updates its LEO                          │
│  └── Advances its HW based on leader's HW    │
│                                               │
│  Follower Fetch Thread:                       │
│  while (true) {                               │
│    FetchResponse = leader.fetch(myLEO);       │
│    appendToLocalLog(FetchResponse.records);    │
│    updateLEO();                               │
│    updateHW(FetchResponse.highWatermark);      │
│  }                                            │
└──────────────────────────────────────────────┘
```

### Follower Fetch Protocol

```
Follower Fetch Sequence:

Follower (LEO=5)                        Leader (LEO=10, HW=8)
    │                                        │
    │──── FetchRequest(offset=5) ──────────►│
    │                                        │
    │◄── FetchResponse ─────────────────────│
    │    records: [5,6,7,8,9]                │
    │    highWatermark: 8                    │
    │                                        │
    │  Follower appends records              │
    │  Follower LEO = 10                     │
    │  Follower HW = min(8, 10) = 8          │
    │                                        │
    │──── FetchRequest(offset=10) ─────────►│
    │                                        │
    │◄── FetchResponse ─────────────────────│
    │    records: []  (caught up)            │
    │    highWatermark: 10  (updated)        │
    │                                        │
```

---

## In-Sync Replicas (ISR)

### What is ISR?

The ISR (In-Sync Replica set) is the subset of replicas that are "caught up" to the leader.

```
ISR Definition:
┌─────────────────────────────────────────────────────┐
│ A replica is "in-sync" if:                           │
│                                                      │
│ 1. It has sent a Fetch request within the last       │
│    replica.lag.time.max.ms (default: 30 seconds)     │
│                                                      │
│ 2. It is connected to ZooKeeper/KRaft                │
│                                                      │
│ Note: ISR is NOT based on message count lag!          │
│ A follower can be behind by millions of messages      │
│ but still be in ISR if it's actively fetching.        │
└─────────────────────────────────────────────────────┘
```

### ISR Dynamics

```
Timeline: ISR Changes

t=0:  ISR = [0, 1, 2]  (all in sync)
       Broker 0 is leader

t=1:  Leader receives new messages rapidly
       Follower on Broker 2 has slow disk

t=30s: Broker 2 hasn't fetched within replica.lag.time.max.ms
       ISR shrinks: ISR = [0, 1]
       WARNING: Under-replicated partition!

t=45s: Broker 2 catches up, resumes fetching
       ISR expands: ISR = [0, 1, 2]

t=60s: Broker 1 crashes
       ISR shrinks: ISR = [0, 2]
       If Broker 0 was leader, remains leader
       If Broker 1 was leader, new leader elected from ISR
```

### ISR and acks Interaction

```
Producer acks settings and ISR:

┌──────────┬───────────────────────────────────────────┐
│ acks=0   │ Don't wait for any acknowledgment.        │
│          │ ISR doesn't matter. Fire and forget.       │
│          │ Possible data loss.                        │
├──────────┼───────────────────────────────────────────┤
│ acks=1   │ Wait for leader to write to local log.    │
│          │ ISR doesn't affect producer directly.      │
│          │ Data loss if leader fails before replicate.│
├──────────┼───────────────────────────────────────────┤
│ acks=all │ Wait for ALL replicas in ISR to write.    │
│ (or -1)  │ Combined with min.insync.replicas=2:      │
│          │ At least 2 replicas must confirm.          │
│          │ Strongest durability guarantee.            │
└──────────┴───────────────────────────────────────────┘
```

### min.insync.replicas

```
Scenario: replication.factor=3, min.insync.replicas=2, acks=all

Case 1: All brokers healthy, ISR=[0,1,2]
  Producer writes → Leader + 2 followers ack → SUCCESS
  
Case 2: One broker down, ISR=[0,1]
  Producer writes → Leader + 1 follower ack → SUCCESS
  (ISR size 2 >= min.insync.replicas 2)

Case 3: Two brokers down, ISR=[0]
  Producer writes → FAILS with NotEnoughReplicasException
  (ISR size 1 < min.insync.replicas 2)
  This prevents writing with insufficient durability
```

---

## High Watermark and Log End Offset

### Definitions

```
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  LEO (Log End Offset):                                    │
│  - The offset of the NEXT message to be written           │
│  - Each replica has its own LEO                           │
│  - Leader LEO >= Follower LEO                             │
│                                                           │
│  HW (High Watermark):                                     │
│  - The offset up to which ALL ISR replicas have replicated│
│  - Consumers can only read up to HW                       │
│  - HW = min(LEO of all ISR replicas)                      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

### Visual Representation

```
Leader Log:
┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
│ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │
└───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘
                                          ▲ LEO=10

Follower 1 Log:
┌───┬───┬───┬───┬───┬───┬───┬───┐
│ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │
└───┴───┴───┴───┴───┴───┴───┴───┘
                                  ▲ LEO=8

Follower 2 Log:
┌───┬───┬───┬───┬───┬───┬───┬───┬───┐
│ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │
└───┴───┴───┴───┴───┴───┴───┴───┴───┘
                                      ▲ LEO=9

ISR = [Leader, Follower1, Follower2]
HW  = min(10, 8, 9) = 8

Consumer can read:  offsets 0-7 (up to HW-1)
Offsets 8-9:        NOT visible to consumers yet (uncommitted)
```

### HW Propagation

```
Step-by-step HW advancement:

Step 1: Producer sends message (offset 10) to Leader
  Leader:    LEO=11, HW=8
  Follower1: LEO=8,  HW=8
  Follower2: LEO=9,  HW=8

Step 2: Follower1 fetches, gets messages 8-10
  Leader:    LEO=11, HW=8  (hasn't recalculated yet)
  Follower1: LEO=11, HW=8  (updated LEO)
  Follower2: LEO=9,  HW=8

Step 3: Follower2 fetches, gets messages 9-10
  Leader:    LEO=11, HW=8  (hasn't recalculated yet)
  Follower1: LEO=11, HW=8
  Follower2: LEO=11, HW=8  (updated LEO)

Step 4: Next fetch from any follower triggers HW recalculation
  Leader recalculates: HW = min(11, 11, 11) = 11
  Leader:    LEO=11, HW=11
  
Step 5: Followers update HW from leader's fetch response
  Follower1: LEO=11, HW=11
  Follower2: LEO=11, HW=11
  
  Messages 8-10 are now visible to consumers!
```

---

## Leader Epoch

### Why Leader Epoch Exists

The leader epoch prevents data inconsistency after leader failover.

```
Problem Without Leader Epoch:

Step 1: Leader (Broker 0) writes message at offset 5
Step 2: Follower (Broker 1) fetches but hasn't replicated yet
Step 3: Broker 0 crashes, Broker 1 becomes leader
Step 4: Broker 1 writes NEW message at offset 5
Step 5: Broker 0 comes back with OLD message at offset 5

CONFLICT! Two different messages at offset 5!
```

### How Leader Epoch Works

```
Leader Epoch = monotonically increasing number assigned to each new leader

leader-epoch-checkpoint file:
┌───────────────────────────────┐
│ LeaderEpoch │ StartOffset     │
│─────────────│────────────────│
│ 0           │ 0               │  Broker 0 was leader from offset 0
│ 1           │ 52              │  Broker 1 became leader at offset 52
│ 2           │ 150             │  Broker 0 became leader again at 150
└───────────────────────────────┘
```

### Epoch-Based Truncation

```
Recovery with Leader Epoch:

Step 1: Broker 0 (old leader, epoch=0) comes back online
Step 2: Sends OffsetsForLeaderEpoch request to new leader (Broker 1)
        "What is the end offset for epoch 0?"
Step 3: Broker 1 responds: "Epoch 0 ended at offset 52"
Step 4: Broker 0 truncates its log to offset 52
        (removes any messages it had beyond 52 that weren't replicated)
Step 5: Broker 0 starts fetching from offset 52 as a follower

Result: No data inconsistency!
```

---

## Unclean Leader Election

### What is Unclean Leader Election?

When ALL ISR replicas are down, should Kafka elect an out-of-sync replica as leader?

```
Scenario: ISR = [Broker 0], Broker 0 crashes

Option A: unclean.leader.election.enable=false (DEFAULT)
┌────────────────────────────────────────────┐
│ Partition becomes UNAVAILABLE               │
│ No reads, no writes                         │
│ Wait for an ISR replica to come back        │
│ NO data loss                                │
│ Choose: CONSISTENCY over AVAILABILITY       │
└────────────────────────────────────────────┘

Option B: unclean.leader.election.enable=true
┌────────────────────────────────────────────┐
│ Out-of-sync replica becomes leader          │
│ Partition is available for reads/writes     │
│ POTENTIAL DATA LOSS (messages not yet       │
│ replicated to the new leader are lost)      │
│ Choose: AVAILABILITY over CONSISTENCY       │
└────────────────────────────────────────────┘
```

### When to Use Unclean Election

```
┌──────────────────────────┬──────────────────────────┐
│ Use unclean=false         │ Use unclean=true          │
│ (Default, Recommended)    │ (Special cases)           │
├──────────────────────────┼──────────────────────────┤
│ Financial transactions    │ Metrics/logging data      │
│ Order processing          │ Click-stream data         │
│ Inventory management      │ Non-critical analytics    │
│ Payment processing        │ Data that can be replayed │
│ Any data you can't lose   │ Availability > consistency│
└──────────────────────────┴──────────────────────────┘
```

---

## Failure Scenarios and Recovery

### Scenario 1: Follower Failure

```
Before: ISR = [0(L), 1, 2]

Broker 2 crashes:
┌──────────┐   ┌──────────┐   ┌──────────┐
│ Broker 0 │   │ Broker 1 │   │ Broker 2 │
│ [P0-L]   │   │ [P0-F]   │   │ [P0-F]   │
│ HEALTHY   │   │ HEALTHY   │   │  DEAD    │
└──────────┘   └──────────┘   └──────────┘

After replica.lag.time.max.ms: ISR = [0(L), 1]
- Producers continue writing (if acks=all, needs min.insync.replicas met)
- Consumers continue reading
- Under-replicated partition alert triggers

Broker 2 recovers:
- Sends OffsetsForLeaderEpoch to leader
- Truncates if needed
- Starts fetching from leader
- Once caught up: ISR = [0(L), 1, 2]
```

### Scenario 2: Leader Failure

```
Before: ISR = [0(L), 1, 2]

Broker 0 (leader) crashes:
1. Controller detects failure
2. Controller picks new leader from ISR: Broker 1
3. ISR becomes: [1(L), 2]
4. Clients get NOT_LEADER error
5. Clients refresh metadata
6. Clients connect to Broker 1

Broker 0 recovers:
1. Broker 0 registers with cluster
2. Becomes follower for P0
3. Sends OffsetsForLeaderEpoch
4. Truncates and catches up
5. Joins ISR: [1(L), 0, 2]
6. Preferred leader election may move leader back to Broker 0
```

### Scenario 3: All Replicas Fail

```
Before: ISR = [0(L), 1, 2]

ALL brokers crash (e.g., datacenter outage):

Option A: Wait for ISR replica (unclean=false)
- Partition unavailable until Broker 0, 1, or 2 comes back
- No data loss guaranteed
- Could be hours of downtime

Option B: Accept non-ISR replica (unclean=true)
- If Broker 2 comes back first (was out of ISR)
- Becomes leader immediately
- Some messages may be lost
- Partition available quickly
```

---

## Rack-Aware Replication

### Why Rack Awareness?

```
Without Rack Awareness:
┌──────────────────────────────┐
│         Rack A                │
│  ┌────────┐  ┌────────┐     │
│  │Broker 0│  │Broker 1│     │  All replicas in same rack!
│  │ P0(L)  │  │ P0(F)  │     │  If Rack A fails, ALL data lost
│  │ P0(F)  │  │        │     │
│  └────────┘  └────────┘     │
└──────────────────────────────┘

With Rack Awareness:
┌──────────────────┐  ┌──────────────────┐
│     Rack A       │  │     Rack B       │
│  ┌────────┐      │  │  ┌────────┐      │
│  │Broker 0│      │  │  │Broker 2│      │
│  │ P0(L)  │      │  │  │ P0(F)  │      │
│  └────────┘      │  │  └────────┘      │
│  ┌────────┐      │  │  ┌────────┐      │
│  │Broker 1│      │  │  │Broker 3│      │
│  │ P0(F)  │      │  │  │        │      │
│  └────────┘      │  │  └────────┘      │
└──────────────────┘  └──────────────────┘
Replicas spread across racks → survives rack failure
```

### Configuration

```properties
# server.properties for each broker
broker.rack=rack-a    # Broker 0, 1
broker.rack=rack-b    # Broker 2, 3
```

```java
// Programmatic topic creation with rack awareness
@Bean
public NewTopic rackAwareTopic() {
    return TopicBuilder.name("orders")
            .partitions(6)
            .replicas(3)       // Kafka automatically distributes across racks
            .build();
}
```

---

## Configuration Deep Dive

### Broker-Level Replication Settings

```properties
# Replication factor for internal topics
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2

# Default for new topics
default.replication.factor=3
min.insync.replicas=2

# Follower fetching
num.replica.fetchers=4                    # Parallel fetch threads
replica.fetch.max.bytes=1048576           # 1 MB per fetch
replica.fetch.wait.max.ms=500             # Max wait time
replica.lag.time.max.ms=30000             # 30s ISR timeout
replica.socket.timeout.ms=30000
replica.socket.receive.buffer.bytes=65536

# Leader election
unclean.leader.election.enable=false      # KEEP FALSE in production
auto.leader.rebalance.enable=true         # Rebalance leaders to preferred
leader.imbalance.check.interval.seconds=300
leader.imbalance.per.broker.percentage=10
```

### Topic-Level Override

```java
// Create topic with specific replication settings
@Bean
public NewTopic criticalTopic() {
    return TopicBuilder.name("financial-transactions")
            .partitions(12)
            .replicas(3)
            .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
            .config(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false")
            .build();
}
```

---

## Spring Boot Replication Settings

```java
@Configuration
public class KafkaReplicationConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092,broker2:9092,broker3:9092");
        
        // Durability settings
        config.put(ProducerConfig.ACKS_CONFIG, "all");           // Wait for all ISR
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory());
        template.setDefaultTopic("orders");
        return template;
    }

    // Example: Sending with durability guarantee
    @Service
    public class OrderProducer {
        
        @Autowired
        private KafkaTemplate<String, Object> kafkaTemplate;

        public void sendOrder(Order order) {
            CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send("orders", order.getId(), order);

            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    // Message was NOT written to all ISR replicas
                    log.error("Failed to send order: {}", order.getId(), ex);
                    // Implement retry or dead letter logic
                } else {
                    // Message written to ALL ISR replicas
                    RecordMetadata metadata = result.getRecordMetadata();
                    log.info("Order {} sent to partition {} offset {}",
                        order.getId(), metadata.partition(), metadata.offset());
                }
            });
        }
    }
}
```

---

## Common Mistakes

### Mistake 1: replication.factor=1 in Production

```
# BAD: No replication
kafka-topics.sh --create --topic orders --partitions 6 --replication-factor 1

# GOOD: Always replicate
kafka-topics.sh --create --topic orders --partitions 6 --replication-factor 3
```

### Mistake 2: acks=all without min.insync.replicas

```properties
# BAD: acks=all + min.insync.replicas=1 (default)
# If ISR shrinks to just leader, acks=all degrades to acks=1

# GOOD: Always pair them
min.insync.replicas=2  # At broker or topic level
# Producer: acks=all
```

### Mistake 3: Enabling Unclean Leader Election for Critical Topics

```properties
# BAD for critical data:
unclean.leader.election.enable=true

# GOOD: Keep false (default) for data safety
unclean.leader.election.enable=false
```

### Mistake 4: Not Monitoring Under-Replicated Partitions

```java
// Monitor under-replicated partitions
try (AdminClient admin = AdminClient.create(props)) {
    Map<TopicPartition, PartitionInfo> partitions = 
        admin.describeTopics(List.of("orders"))
             .allTopicNames().get();
    
    // Check for under-replicated
    for (TopicPartitionInfo pInfo : partitions.values()) {
        if (pInfo.isr().size() < pInfo.replicas().size()) {
            log.warn("Under-replicated: topic={}, partition={}, ISR={}/{}", 
                topic, pInfo.partition(), pInfo.isr().size(), pInfo.replicas().size());
        }
    }
}
```

---

## Performance Considerations

### Replication Throughput

```
Factors affecting replication speed:
┌──────────────────────────────────────────────────────┐
│ Factor                 │ Impact                       │
│───────────────────────│─────────────────────────────│
│ num.replica.fetchers   │ More threads = faster catch-up│
│ replica.fetch.max.bytes│ Larger fetch = fewer requests │
│ Network bandwidth      │ Cross-rack = slower           │
│ Disk I/O speed         │ SSD >> HDD for replication    │
│ Number of partitions   │ More partitions = more work   │
│ Message size           │ Larger messages = more I/O    │
│ Compression            │ Less network, more CPU        │
└──────────────────────────────────────────────────────┘
```

### Replication Factor vs Performance

```
Trade-offs:
┌────────────────┬───────────┬──────────┬─────────────┐
│ Replication    │ Durability│ Latency  │ Storage     │
│ Factor         │           │ (acks=all)│ Cost        │
│───────────────│──────────│─────────│────────────│
│ 1              │ LOW       │ LOW      │ 1x          │
│ 2              │ MEDIUM    │ MEDIUM   │ 2x          │
│ 3 (recommended)│ HIGH      │ MEDIUM   │ 3x          │
│ 5              │ VERY HIGH │ HIGH     │ 5x          │
└────────────────┴───────────┴──────────┴─────────────┘

Production recommendation: replication.factor=3, min.insync.replicas=2
This tolerates 1 broker failure with no data loss and no availability impact.
```

---

## Interview Questions

### Q1: Explain the difference between LEO and High Watermark.

**Answer:**
- **LEO (Log End Offset)** is the offset of the next message to be written to a replica's log. Each replica (leader and followers) has its own LEO.
- **High Watermark (HW)** is the offset up to which all ISR replicas have replicated. It equals `min(LEO of all ISR replicas)`. Consumers can only read messages up to the HW. Messages between HW and leader's LEO are "uncommitted" and not visible to consumers. The HW ensures consumers never read messages that could be lost if the leader fails.

### Q2: What happens when min.insync.replicas is not met?

**Answer:**
If a producer sends with `acks=all` and the number of ISR replicas drops below `min.insync.replicas`, the broker rejects the write with a `NotEnoughReplicasException`. The partition can still be read by consumers (existing data is available), but no new writes are accepted. This prevents writing data with insufficient durability guarantees. Consumers are not affected.

### Q3: Explain the ISR shrink/expand mechanism.

**Answer:**
A follower is removed from ISR if it hasn't sent a Fetch request to the leader within `replica.lag.time.max.ms` (default 30s). This can happen due to slow disk, network issues, GC pauses, or broker crash. When the follower catches up (its LEO reaches the leader's LEO), it's added back to the ISR. ISR changes are propagated through the controller and metadata updates.

### Q4: What is Leader Epoch and why is it important?

**Answer:**
Leader Epoch is a monotonically increasing number assigned each time a new leader is elected. It prevents data inconsistency after leader failover by allowing recovering replicas to determine exactly where to truncate their logs. Without it, a recovering old leader might have messages at offsets that conflict with the new leader's messages at the same offsets.

### Q5: Should you enable unclean leader election? When?

**Answer:**
Default is `false` (recommended for most cases). Enable only when availability is more important than data consistency, such as for metrics, logs, or click-stream data that can be replayed. Never enable for financial, transactional, or business-critical data. With unclean election disabled, a partition becomes unavailable if all ISR replicas fail, but no data is lost.

---

## Best Practices Summary

```
Replication Production Checklist:
┌──────────────────────────────────────────────────────┐
│ [ ] replication.factor=3 for all production topics    │
│ [ ] min.insync.replicas=2                             │
│ [ ] Producer acks=all for critical data               │
│ [ ] unclean.leader.election.enable=false              │
│ [ ] Enable rack-aware replication                     │
│ [ ] Monitor under-replicated partitions (alert!)      │
│ [ ] Monitor ISR shrink/expand rate                    │
│ [ ] Set num.replica.fetchers=4 for faster replication │
│ [ ] Test broker failure scenarios in staging           │
│ [ ] Have runbook for under-replicated partitions      │
│ [ ] Plan for rolling restart procedures                │
│ [ ] Verify preferred leader election is enabled       │
└──────────────────────────────────────────────────────┘
```

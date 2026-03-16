# Kafka Rebalancing Explained - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [What is Rebalancing?](#what-is-rebalancing)
3. [Rebalance Triggers](#rebalance-triggers)
4. [Eager Rebalance Protocol](#eager-rebalance-protocol)
5. [Cooperative Rebalance Protocol](#cooperative-rebalance-protocol)
6. [Rebalance Impact on Applications](#rebalance-impact-on-applications)
7. [ConsumerRebalanceListener](#consumerrebalancelistener)
8. [Minimizing Rebalance Impact](#minimizing-rebalance-impact)
9. [Static Group Membership Details](#static-group-membership-details)
10. [Incremental Cooperative Rebalancing](#incremental-cooperative-rebalancing)
11. [Spring Boot Rebalance Handling](#spring-boot-rebalance-handling)
12. [Debugging Rebalances](#debugging-rebalances)
13. [Common Mistakes](#common-mistakes)
14. [Interview Questions](#interview-questions)

---

## Introduction

Rebalancing is the process of redistributing partition assignments among consumers in a group. While essential for fault tolerance and scaling, rebalances can disrupt message processing. Understanding and minimizing their impact is critical for production Kafka applications.

---

## What is Rebalancing?

```
Rebalancing Concept:

Before (3 consumers, 6 partitions):
  C1: [P0, P1]    C2: [P2, P3]    C3: [P4, P5]

Consumer C3 crashes!

Rebalance redistributes C3's partitions:
  C1: [P0, P1, P4]    C2: [P2, P3, P5]

The surviving consumers pick up the work.
Processing continues without data loss.
```

---

## Rebalance Triggers

```
┌──────────────────────────────────────────────────────────┐
│                 REBALANCE TRIGGERS                         │
│                                                           │
│  1. Consumer joins group                                  │
│     - New instance started                                │
│     - Application scaled up                               │
│                                                           │
│  2. Consumer leaves group                                 │
│     - consumer.close() called (graceful shutdown)         │
│     - Application scaled down                             │
│                                                           │
│  3. Consumer fails (detected by coordinator)              │
│     - No heartbeat for session.timeout.ms (crash, network)│
│     - No poll() for max.poll.interval.ms (stuck processing)│
│                                                           │
│  4. Topic changes                                         │
│     - New partition added to subscribed topic             │
│     - Topic deleted (if subscribed via pattern)           │
│     - New topic matches subscription pattern              │
│                                                           │
│  5. Coordinator failover                                  │
│     - Group coordinator broker crashes                    │
│     - Group migrates to new coordinator                   │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Eager Rebalance Protocol

```
Eager Protocol (Stop-the-World):

Step 1: Trigger detected (e.g., C3 missed heartbeat)
┌──────┐ ┌──────┐ ┌──────┐
│ C1   │ │ C2   │ │ C3   │
│[P0,P1]│ │[P2,P3]│ │ DEAD │
└──────┘ └──────┘ └──────┘

Step 2: ALL consumers REVOKE ALL partitions
┌──────┐ ┌──────┐
│ C1   │ │ C2   │
│ []   │ │ []   │ ← ALL partitions released!
│PAUSED│ │PAUSED│ ← ALL processing stopped!
└──────┘ └──────┘

Step 3: JoinGroup phase
  - All consumers send JoinGroup request
  - Coordinator waits for all members
  - Leader receives membership list

Step 4: SyncGroup phase
  - Leader computes new assignment
  - Assignment distributed to all

Step 5: Resume processing
┌──────────┐ ┌──────────┐
│ C1       │ │ C2       │
│[P0,P1,P4]│ │[P2,P3,P5]│
│ RUNNING  │ │ RUNNING  │
└──────────┘ └──────────┘

Total downtime: Steps 2-5 (seconds to minutes)
ALL partitions stopped, even those that didn't change assignment
```

---

## Cooperative Rebalance Protocol

```
Cooperative Protocol (Incremental):

Step 1: First rebalance - determine what needs to move
┌──────────┐ ┌──────────┐
│ C1       │ │ C2       │
│[P0,P1]   │ │[P2,P3]   │ C3 died, need to reassign P4,P5
│PROCESSING│ │PROCESSING│ ← P0,P1,P2,P3 STILL PROCESSING!
└──────────┘ └──────────┘

Step 2: Only affected partitions revoked
  No partitions need to be taken from C1 or C2
  P4, P5 were on dead C3 → need assignment

Step 3: Second rebalance - assign orphaned partitions
┌──────────────┐ ┌──────────────┐
│ C1           │ │ C2           │
│[P0, P1, P4] │ │[P2, P3, P5] │
│ PROCESSING   │ │ PROCESSING   │
└──────────────┘ └──────────────┘

Downtime: ZERO for P0,P1,P2,P3
Only P4,P5 had brief unavailability (they were on dead C3 anyway)
```

### Scaling Up with Cooperative

```
Adding C3 to group (C1=[P0,P1,P2], C2=[P3,P4,P5]):

Cooperative:
  Rebalance 1: Decide P2 moves from C1 to C3, P5 moves from C2 to C3
    - C1 revokes P2 only (keeps P0,P1 processing)
    - C2 revokes P5 only (keeps P3,P4 processing)
  Rebalance 2: Assign P2 and P5 to C3
    - C1=[P0,P1], C2=[P3,P4], C3=[P2,P5]
    
  Total: Only P2 and P5 had brief pause
  P0,P1,P3,P4: Zero interruption!
```

---

## Rebalance Impact on Applications

```
Impact Assessment:
┌──────────────────────────────────────────────────────────┐
│ Impact Type          │ Eager        │ Cooperative         │
│─────────────────────│─────────────│────────────────────│
│ Processing pause     │ ALL partitions│ Only moved ones     │
│ Duration             │ Seconds-mins │ Seconds              │
│ Duplicate processing │ Possible     │ Possible (less)      │
│ Consumer lag spike   │ Large        │ Small                │
│ Database connections │ May spike    │ Gradual              │
│ External API calls   │ May timeout  │ Minimal impact       │
│ State store rebuild  │ Required     │ Minimal              │
└──────────────────────────────────────────────────────────┘

Real-world impact of a 30-second eager rebalance:
  - 30 seconds of zero processing across ALL partitions
  - At 10,000 msgs/sec: 300,000 messages queued
  - Consumer lag spikes from 0 to 300,000
  - p99 latency spikes from 5ms to 30+ seconds
  - Downstream services may timeout waiting for events
```

---

## ConsumerRebalanceListener

```java
// Custom rebalance listener for cleanup and state management
public class OrderRebalanceListener implements ConsumerRebalanceListener {
    
    private final Map<TopicPartition, OffsetAndMetadata> currentOffsets;
    private final Consumer<?, ?> consumer;
    
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.info("Partitions revoked: {}", partitions);
        
        // 1. Commit current offsets before losing partitions
        if (!currentOffsets.isEmpty()) {
            consumer.commitSync(currentOffsets);
            log.info("Committed offsets before revocation: {}", currentOffsets);
        }
        
        // 2. Flush any buffered data
        flushBuffers(partitions);
        
        // 3. Close any partition-specific resources
        for (TopicPartition partition : partitions) {
            closePartitionResources(partition);
        }
    }
    
    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("Partitions assigned: {}", partitions);
        
        // 1. Initialize resources for new partitions
        for (TopicPartition partition : partitions) {
            initPartitionResources(partition);
        }
        
        // 2. Optionally seek to specific offsets
        // consumer.seek(partition, specificOffset);
    }
    
    // For cooperative protocol
    // @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        // Called when partitions are lost due to consumer failure
        // Different from revoked: these partitions may already be
        // assigned to another consumer
        log.warn("Partitions LOST (may already be reassigned): {}", partitions);
        // Do NOT commit offsets here - might overwrite new owner's offsets
        // Just clean up local state
        for (TopicPartition partition : partitions) {
            cleanupLocalState(partition);
        }
    }
}
```

---

## Minimizing Rebalance Impact

### Strategy 1: Use Cooperative Rebalancing

```java
config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
    CooperativeStickyAssignor.class.getName());
```

### Strategy 2: Static Group Membership

```java
config.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, 
    System.getenv("HOSTNAME"));
config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 300000); // 5 min
```

### Strategy 3: Tune Heartbeat and Poll Settings

```java
// Fast failure detection without false positives
config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 45000);

// Prevent kicks from slow processing
config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600000); // 10 min
config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);  // Smaller batches
```

### Strategy 4: Graceful Shutdown

```java
@PreDestroy
public void shutdown() {
    // Graceful shutdown reduces rebalance time
    // consumer.close() sends LeaveGroup → immediate rebalance
    // Without close(): coordinator waits session.timeout.ms
    consumer.close(Duration.ofSeconds(30));
}
```

---

## Static Group Membership Details

```
Dynamic vs Static Membership During Rolling Deploy:

Dynamic (2 rebalances per restart):
  t=0:   Pod-1 stops → LeaveGroup → Rebalance #1
  t=30s: Rebalance #1 completes
  t=35s: Pod-1 starts → JoinGroup → Rebalance #2
  t=65s: Rebalance #2 completes
  
  3 pods × 2 rebalances = 6 rebalances for rolling deploy!

Static (0 rebalances per restart):
  t=0:   Pod-1 stops (instance.id="pod-1")
         Coordinator: "pod-1 still has 300s before timeout"
         NO rebalance!
  t=35s: Pod-1 starts with same instance.id="pod-1"
         Coordinator: "Welcome back pod-1, here are your partitions"
         NO rebalance!
  
  3 pods × 0 rebalances = 0 rebalances for rolling deploy!
```

---

## Incremental Cooperative Rebalancing

### How It Works Internally

```
Cooperative Sticky: Two-Phase Rebalance

Phase 1: "What needs to change?"
┌─────────────────────────────────────────────────────┐
│ All consumers join with their CURRENT assignments    │
│ Leader computes DESIRED assignments                  │
│ Leader identifies which partitions must MOVE          │
│ Only MOVING partitions are revoked from current owner│
│ Other partitions continue processing                 │
└─────────────────────────────────────────────────────┘

Phase 2: "Assign the moved partitions"
┌─────────────────────────────────────────────────────┐
│ Revoked partitions are now unassigned                │
│ Second rebalance assigns them to new consumers       │
│ No other partitions are affected                     │
└─────────────────────────────────────────────────────┘
```

---

## Spring Boot Rebalance Handling

```java
@Configuration
public class RebalanceAwareConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            rebalanceAwareFactory(ConsumerFactory<String, Object> cf) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(6);
        
        // Use cooperative rebalancing
        factory.getContainerProperties().setAckMode(AckMode.MANUAL);
        
        // Custom rebalance listener
        factory.getContainerProperties()
            .setConsumerRebalanceListener(new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                    log.info("Partitions being revoked: {}", parts);
                }
                
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> parts) {
                    log.info("Partitions assigned: {}", parts);
                }
            });
        
        return factory;
    }
}
```

---

## Debugging Rebalances

### Identifying Frequent Rebalances

```bash
# Check consumer group state
kafka-consumer-groups.sh --bootstrap-server broker1:9092 \
  --group order-group --describe --state

# Look for rebalance in consumer logs
grep -i "rebalance\|revoked\|assigned" consumer.log

# Key log messages to look for:
# "Attempt to heartbeat failed since group is rebalancing"
# "Revoking previously assigned partitions"
# "Setting newly assigned partitions"
# "Member consumer-X sending LeaveGroup"
```

### Common Causes of Frequent Rebalances

```
Frequent Rebalance Causes and Solutions:
┌──────────────────────────────────┬────────────────────────────┐
│ Cause                            │ Solution                    │
├──────────────────────────────────┼────────────────────────────┤
│ Long processing exceeding        │ Increase max.poll.interval  │
│ max.poll.interval.ms             │ or reduce max.poll.records  │
│                                  │                             │
│ GC pauses exceeding              │ Tune JVM GC, increase       │
│ session.timeout.ms               │ session.timeout.ms          │
│                                  │                             │
│ Rolling deployments              │ Use static group membership │
│                                  │                             │
│ Unstable network                 │ Increase session.timeout.ms │
│                                  │                             │
│ Consumer OOM/crash loop          │ Fix memory leaks, increase  │
│                                  │ heap                        │
│                                  │                             │
│ Eager rebalancing protocol       │ Switch to cooperative       │
│                                  │ sticky assignor             │
└──────────────────────────────────┴────────────────────────────┘
```

---

## Common Mistakes

### Mistake 1: Not Using Cooperative Rebalancing

```java
// BAD: Default eager rebalancing
// Every rebalance stops ALL partition processing

// GOOD: Cooperative for minimal disruption
config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
    CooperativeStickyAssignor.class.getName());
```

### Mistake 2: Not Committing Offsets Before Revocation

```java
// BAD: Offsets lost during rebalance
// After revocation, uncommitted progress is lost
// Messages will be reprocessed after rebalance

// GOOD: Commit in onPartitionsRevoked
public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
    consumer.commitSync(currentOffsets);
}
```

---

## Interview Questions

### Q1: Explain the difference between eager and cooperative rebalancing.

**Answer:**
**Eager rebalancing**: All consumers revoke ALL partitions simultaneously, then rejoin and get new assignments. This causes a "stop-the-world" pause where no partition is being processed. **Cooperative rebalancing**: Only partitions that need to move are revoked, in two phases. First, the group identifies which partitions must change consumers. Only those are revoked. In a second rebalance, they're assigned to new consumers. Unaffected partitions continue processing throughout, minimizing disruption.

### Q2: How would you minimize rebalance impact in a Kubernetes environment?

**Answer:**
Use (1) `CooperativeStickyAssignor` for incremental rebalancing; (2) Static group membership with `group.instance.id` set to the pod hostname and increased `session.timeout.ms` to cover restart windows; (3) Graceful shutdown hooks that call `consumer.close()` for immediate LeaveGroup; (4) Tune `max.poll.interval.ms` and `max.poll.records` to prevent processing timeouts; (5) Use KEDA for lag-based autoscaling that respects partition count limits.

### Q3: What is the ConsumerRebalanceListener and when should you use it?

**Answer:**
`ConsumerRebalanceListener` is a callback interface with `onPartitionsRevoked()` and `onPartitionsAssigned()` methods. Use it to: commit offsets before partitions are taken away (prevent reprocessing), flush buffered data, close partition-specific resources (DB connections, file handles), initialize state for newly assigned partitions, or seek to specific offsets. It's essential for any consumer that maintains local state or uses manual offset management.

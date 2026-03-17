# Consumer Lag Monitoring

## Table of Contents
1. [Introduction](#introduction)
2. [What is Consumer Lag?](#what-is-consumer-lag)
3. [Why Lag Matters](#why-lag-matters)
4. [Measuring Lag](#measuring-lag)
5. [Lag Monitoring Tools](#lag-monitoring-tools)
6. [Alerting on Lag](#alerting-on-lag)
7. [Troubleshooting High Lag](#troubleshooting)
8. [Lag Reduction Strategies](#lag-reduction)
9. [Spring Boot Lag Metrics](#spring-boot-metrics)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Consumer lag is the single most important operational metric for Kafka consumer applications. It tells you how far behind your consumers are from the latest data, directly impacting data freshness and user experience.

---

## What is Consumer Lag?

```
Consumer Lag = Latest Offset - Consumer's Committed Offset

Example:
  Topic: order.events, Partition 0
  
  Offsets: [0][1][2][3][4][5][6][7][8][9][10][11][12]
                                    ▲              ▲
                                    │              │
                              Committed         Latest
                              Offset (7)       Offset (12)
  
  Lag = 12 - 7 = 5 messages

  This means 5 messages are waiting to be processed.

Per-Partition Lag:
  ┌───────────┬──────────────┬────────────────┬─────────┐
  │ Partition │ Latest Offset│ Committed Offset│ Lag     │
  ├───────────┼──────────────┼────────────────┼─────────┤
  │     0     │    12,450    │     12,448     │    2    │
  │     1     │    11,230    │     11,230     │    0    │
  │     2     │    13,100    │      8,500     │  4,600  │
  ├───────────┼──────────────┼────────────────┼─────────┤
  │   Total   │              │                │  4,602  │
  └───────────┴──────────────┴────────────────┴─────────┘
  
  Partition 2 has a problem! 4,600 messages behind.
```

---

## Why Lag Matters

```
Impact of Consumer Lag:

Low Lag (< 100):
  ✓ Near real-time processing
  ✓ Fresh data for downstream systems
  ✓ Good user experience

Medium Lag (100 - 10,000):
  ⚠ Seconds to minutes of delay
  ⚠ Stale dashboards and reports
  ⚠ Delayed notifications

High Lag (> 10,000):
  ✗ Minutes to hours of delay
  ✗ Business impact (missed SLAs)
  ✗ Potential data loss (if retention expires)
  ✗ Memory pressure on consumers

Critical: Lag > Retention
  ✗✗✗ DATA LOSS!
  If lag exceeds topic retention period,
  unprocessed messages are DELETED before consumption.
  
  Example: Retention = 7 days, Consumer down for 8 days
           → 1 day of messages permanently lost
```

---

## Measuring Lag

### Using kafka-consumer-groups CLI

```bash
# Describe a consumer group
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-service \
  --describe

# Output:
# GROUP          TOPIC         PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# payment-service order.events  0          12448           12450           2
# payment-service order.events  1          11230           11230           0
# payment-service order.events  2          8500            13100           4600
```

### Programmatic Lag Calculation

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class ConsumerLagCalculator {

    private final AdminClient adminClient;
    private final Consumer<String, String> consumer;

    public Map<TopicPartition, Long> calculateLag(String groupId) {
        Map<TopicPartition, Long> lagMap = new HashMap<>();

        // Get committed offsets for the group
        Map<TopicPartition, OffsetAndMetadata> committed =
            adminClient.listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata().get();

        // Get end offsets (latest)
        Map<TopicPartition, Long> endOffsets =
            consumer.endOffsets(committed.keySet());

        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry :
                committed.entrySet()) {
            TopicPartition tp = entry.getKey();
            long committedOffset = entry.getValue().offset();
            long endOffset = endOffsets.getOrDefault(tp, 0L);
            long lag = endOffset - committedOffset;
            lagMap.put(tp, lag);

            if (lag > 1000) {
                log.warn("High lag on {}: {} messages behind",
                    tp, lag);
            }
        }

        return lagMap;
    }
}
```

---

## Lag Monitoring Tools

### Burrow (LinkedIn)

```
Burrow is purpose-built for consumer lag monitoring:

Features:
  - Evaluates lag over time (not just snapshots)
  - Detects STALLED consumers (committed offset not moving)
  - Detects STOPPED consumers (no recent commits)
  - HTTP API for integration
  - Supports multiple Kafka clusters

Lag Status:
  OK:       Lag is stable or decreasing
  WARNING:  Lag is increasing slowly
  ERROR:    Lag is increasing rapidly or stalled
  STOP:     Consumer has stopped committing

Configuration:
  [kafka "production"]
  broker=broker1:9092
  broker=broker2:9092
  broker=broker3:9092

  [consumer.lag]
  min-window=10
  expire-group=604800  # 7 days
```

### Prometheus + Grafana

```yaml
# Prometheus alerting rules for consumer lag
groups:
  - name: kafka-consumer-lag
    rules:
      - alert: KafkaConsumerLagGrowing
        expr: |
          rate(kafka_consumer_group_lag[5m]) > 0
          AND kafka_consumer_group_lag > 1000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Consumer lag growing for {{ $labels.group }}"
          description: |
            Consumer group {{ $labels.group }} on topic
            {{ $labels.topic }} partition {{ $labels.partition }}
            has lag {{ $value }} and is growing.

      - alert: KafkaConsumerLagCritical
        expr: kafka_consumer_group_lag > 100000
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Critical consumer lag: {{ $labels.group }}"
```

---

## Alerting on Lag

```
Smart Alerting Strategy:

DON'T alert on absolute lag value alone:
  ✗ "Lag > 1000" fires constantly during traffic spikes
  ✗ Different consumer groups have different acceptable lags

DO alert on lag BEHAVIOR:
  ✓ Rate of change: "Lag increasing for > 10 minutes"
  ✓ Stalled consumer: "Committed offset unchanged for 5 minutes"
  ✓ Lag exceeding retention: "Lag > 80% of retention capacity"

Alert Matrix:
┌───────────────────────────┬─────────────┬────────────────────┐
│ Condition                 │ Severity    │ Action             │
├───────────────────────────┼─────────────┼────────────────────┤
│ Lag growing > 10 min      │ WARNING     │ Investigate         │
│ Lag growing > 30 min      │ CRITICAL    │ Page on-call        │
│ Consumer stalled > 5 min  │ CRITICAL    │ Page on-call        │
│ Lag > 50% retention cap   │ CRITICAL    │ Immediate action    │
│ Lag spike (10x normal)    │ WARNING     │ Check traffic spike │
│ DLT messages appearing    │ WARNING     │ Check error logs    │
└───────────────────────────┴─────────────┴────────────────────┘
```

---

## Troubleshooting High Lag

```
Troubleshooting Decision Tree:

Is lag growing or stable?
├── GROWING: Production rate > consumption rate
│   ├── Did production rate increase? → Traffic spike
│   │   └── Scale consumers (add instances)
│   │
│   └── Did consumption rate decrease? → Consumer problem
│       ├── Is processing slow? → Check downstream deps
│       ├── Are there many errors? → Check error logs
│       ├── Is consumer paused? → Check rebalancing
│       └── Resource constraints? → Check CPU/memory
│
├── STABLE but HIGH: Historical backlog
│   ├── Is this expected? (batch consumer)
│   │   └── Acceptable — set appropriate threshold
│   └── Was consumer recently restarted?
│       └── It's catching up — monitor trend
│
└── SPIKING: Intermittent issues
    ├── GC pauses? → Tune JVM
    ├── Rebalancing? → Check consumer health
    └── Network issues? → Check connectivity
```

### Quick Investigation Commands

```bash
# Check consumer group status
kafka-consumer-groups.sh --describe --group payment-service \
  --bootstrap-server localhost:9092

# Check if consumer is actually running
kafka-consumer-groups.sh --describe --group payment-service \
  --bootstrap-server localhost:9092 --state

# Check topic production rate
kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic order.events --time -1  # Latest offsets

# Monitor consumer lag in real-time
watch -n 5 'kafka-consumer-groups.sh --describe \
  --group payment-service --bootstrap-server localhost:9092'
```

---

## Lag Reduction Strategies

```
Strategy 1: Scale Horizontally
  Add more consumer instances (up to partition count)
  3 partitions → max 3 consumers in the group

Strategy 2: Increase Partitions
  More partitions = more parallelism
  But: increasing partitions on existing topics requires care

Strategy 3: Optimize Processing
  Profile your consumer — where's the time spent?
  Common bottlenecks: DB writes, API calls, serialization

Strategy 4: Batch Processing
  Process messages in batches (bulk DB inserts)
  Commit offsets after batch completion

Strategy 5: Async Processing
  Decouple consumption from processing
  Consumer puts messages in an in-memory queue
  Worker threads process from the queue

Strategy 6: Skip/Catch Up
  For non-critical consumers (analytics), consider
  resetting to latest offset to skip the backlog
  Only if you can accept data loss for historical data
```

---

## Spring Boot Lag Metrics

```java
@Component
@RequiredArgsConstructor
public class KafkaLagMetrics {

    private final MeterRegistry meterRegistry;
    private final AdminClient adminClient;

    @Scheduled(fixedDelay = 10000) // Every 10 seconds
    public void recordLagMetrics() {
        try {
            Map<String, ConsumerGroupDescription> groups =
                adminClient.describeConsumerGroups(
                    List.of("payment-service", "inventory-service"))
                    .all().get();

            for (var entry : groups.entrySet()) {
                String groupId = entry.getKey();
                Map<TopicPartition, OffsetAndMetadata> offsets =
                    adminClient.listConsumerGroupOffsets(groupId)
                        .partitionsToOffsetAndMetadata().get();

                for (var offsetEntry : offsets.entrySet()) {
                    TopicPartition tp = offsetEntry.getKey();
                    long committed = offsetEntry.getValue().offset();

                    // Get end offset
                    try (KafkaConsumer<String, String> tempConsumer =
                            createTempConsumer()) {
                        Map<TopicPartition, Long> endOffsets =
                            tempConsumer.endOffsets(Set.of(tp));
                        long lag = endOffsets.get(tp) - committed;

                        meterRegistry.gauge("kafka.consumer.lag",
                            Tags.of(
                                "group", groupId,
                                "topic", tp.topic(),
                                "partition",
                                    String.valueOf(tp.partition())),
                            lag);
                    }
                }
            }
        } catch (Exception e) {
            log.error("Failed to record lag metrics", e);
        }
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Alerting on absolute lag only | False alarms during spikes | Alert on rate of change |
| Not monitoring per-partition | Miss partition-level issues | Break down by partition |
| Ignoring stalled consumers | Silent processing halt | Alert on commit rate = 0 |
| No lag-to-retention comparison | Risk of data loss | Alert when lag > 80% retention |
| Checking lag only at group level | Miss partition imbalance | Monitor per-partition lag |
| No historical lag data | Can't spot trends | Store lag metrics in Prometheus |

---

## Best Practices

1. **Monitor lag per partition** — group-level totals hide partition-level problems.
2. **Alert on rate of change** — not just absolute values.
3. **Track committed offset rate** — 0 rate means stalled consumer.
4. **Compare lag to retention** — alert before data loss.
5. **Use Burrow** for sophisticated lag evaluation.
6. **Set different thresholds per group** — real-time vs batch consumers.
7. **Include lag in SLO/SLI** — "processing latency < 5 seconds for 99.9% of messages."
8. **Automate remediation** — auto-scale consumers when lag exceeds threshold.

---

## Interview Questions

### Q1: Consumer lag for a group has been steadily increasing for 2 hours. How do you diagnose and fix this?

**Answer**: Diagnosis steps: (1) Check if production rate increased (traffic spike). (2) Check if consumption rate decreased (slow consumer). (3) Check consumer health: are all instances running? Any recent rebalances? (4) Check downstream dependencies: is the database slow? External API timeout? (5) Check GC pauses and resource usage.

Fix depends on cause: (a) Traffic spike → add more consumer instances. (b) Slow processing → optimize code, increase batch size. (c) Downstream issue → fix the dependency, add circuit breaker. (d) Resource constraint → allocate more CPU/memory.

### Q2: What's the difference between consumer lag and end-to-end latency?

**Answer**: Consumer lag measures how many messages are unprocessed (a count). End-to-end latency measures how long it takes from message production to consumption (a duration). High lag doesn't always mean high latency — if messages are produced in bursts but consumed steadily, lag spikes during bursts but latency stays low. Conversely, a consumer with zero lag might have high processing latency if it takes a long time to process each message after consumption.

### Q3: How would you handle a situation where consumer lag exceeds the topic's retention period?

**Answer**: This is a data loss scenario — messages will be deleted before consumption. Immediate actions: (1) Alert operations team. (2) Increase retention temporarily (`retention.ms`). (3) Diagnose why the consumer is so far behind. (4) If data is critical, check if replicated to another system. (5) For future prevention: set up alerts for "lag > 80% of retention capacity" and auto-scale consumers.

---

*Next: [03-kafka-metrics.md](./03-kafka-metrics.md) - Kafka Broker Metrics*

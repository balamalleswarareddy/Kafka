# Kafka Broker and Client Metrics (JMX)

## Table of Contents
1. [Introduction](#introduction)
2. [JMX Metrics Overview](#jmx-overview)
3. [Critical Broker Metrics](#critical-broker-metrics)
4. [Producer Client Metrics](#producer-metrics)
5. [Consumer Client Metrics](#consumer-metrics)
6. [Topic and Partition Metrics](#topic-metrics)
7. [JMX Exporter for Prometheus](#jmx-exporter)
8. [Grafana Dashboard Examples](#grafana-dashboards)
9. [Common Mistakes](#common-mistakes)
10. [Best Practices](#best-practices)
11. [Interview Questions](#interview-questions)

---

## Introduction

Kafka exposes hundreds of metrics through Java Management Extensions (JMX). This chapter covers the most important metrics for broker, producer, and consumer monitoring — the ones that tell you the health and performance of your Kafka ecosystem.

---

## JMX Metrics Overview

```
Kafka JMX Metric Categories:

kafka.server:type=BrokerTopicMetrics     → Message/byte rates
kafka.server:type=ReplicaManager         → Replication health
kafka.controller:type=KafkaController    → Controller state
kafka.network:type=RequestMetrics        → Request latency
kafka.log:type=LogManager               → Log/segment stats
kafka.consumer:type=consumer-metrics     → Consumer performance
kafka.producer:type=producer-metrics     → Producer performance

Accessing JMX:
  1. Enable JMX on broker:
     KAFKA_JMX_PORT=9999
     KAFKA_JMX_HOSTNAME=localhost
  
  2. Connect with JConsole, JMX Exporter, or programmatically
```

---

## Critical Broker Metrics

### Tier 1: Must Monitor (P0)

```
┌─────────────────────────────────────────────────────────────┐
│ Metric                        │ MBean Name                  │
│ UnderReplicatedPartitions     │ kafka.server:type=           │
│                               │  ReplicaManager,            │
│                               │  name=UnderReplicatedParts  │
│                               │                             │
│ CRITICAL: Should ALWAYS be 0  │                             │
│ > 0 means data is at risk     │                             │
│ of loss if another broker     │                             │
│ fails before replication      │                             │
│ catches up.                   │                             │
├───────────────────────────────┼─────────────────────────────┤
│ OfflinePartitionsCount        │ kafka.controller:type=       │
│                               │  KafkaController,           │
│                               │  name=OfflinePartitionsCount│
│                               │                             │
│ CRITICAL: Should ALWAYS be 0  │                             │
│ > 0 means partitions are      │                             │
│ UNAVAILABLE for reads/writes  │                             │
├───────────────────────────────┼─────────────────────────────┤
│ ActiveControllerCount         │ kafka.controller:type=       │
│                               │  KafkaController,           │
│                               │  name=ActiveControllerCount │
│                               │                             │
│ CRITICAL: Exactly 1 per       │                             │
│ cluster. 0 = no controller.   │                             │
│ > 1 = split-brain (DANGER!)   │                             │
├───────────────────────────────┼─────────────────────────────┤
│ ISRShrinksPerSec              │ kafka.server:type=           │
│                               │  ReplicaManager,            │
│                               │  name=IsrShrinksPerSec      │
│                               │                             │
│ WARNING: Sustained shrinks    │                             │
│ indicate broker health issues │                             │
└───────────────────────────────┴─────────────────────────────┘
```

### Tier 2: Important Metrics (P1)

```
Throughput:
  MessagesInPerSec          → Messages received/sec per broker
  BytesInPerSec             → Bytes received/sec per broker
  BytesOutPerSec            → Bytes sent/sec per broker
  
  ┌─────────────────────────────────────────────────┐
  │ MessagesInPerSec = Total messages across all    │
  │ topics received by this broker.                 │
  │                                                 │
  │ Normal: 10,000 - 100,000/sec per broker         │
  │ Alert: Sudden drop (broker issue) or spike      │
  │        (traffic event)                          │
  └─────────────────────────────────────────────────┘

Request Latency:
  RequestMetrics,name=TotalTimeMs,request=Produce
  RequestMetrics,name=TotalTimeMs,request=FetchConsumer
  RequestMetrics,name=TotalTimeMs,request=FetchFollower
  
  ┌─────────────────────────────────────────────────┐
  │ Track percentiles: p50, p95, p99, p999          │
  │                                                 │
  │ Normal produce p99: < 10ms                      │
  │ Normal fetch p99:   < 50ms                      │
  │ Alert threshold:    p99 > 100ms sustained       │
  └─────────────────────────────────────────────────┘

Log:
  LogFlushRateAndTimeMs    → Log flush latency
  LogEndOffset             → Latest offset per partition
  LogStartOffset           → Earliest offset per partition
```

### Tier 3: Resource Metrics

```
Disk:
  kafka.log:type=LogManager,name=LogDirectoryOffline
  linux.disk_usage_percent
  linux.disk_io_rate

Network:
  kafka.network:type=RequestChannel,name=RequestQueueSize
  kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent
  
  ┌─────────────────────────────────────────────────┐
  │ NetworkProcessorAvgIdlePercent:                  │
  │ Idle% < 30% means network threads are saturated │
  │ Action: Increase num.network.threads             │
  └─────────────────────────────────────────────────┘

JVM:
  java.lang:type=GarbageCollector → GC count, GC time
  java.lang:type=Memory          → Heap used, non-heap
  java.lang:type=Threading        → Thread count
```

---

## Producer Client Metrics

```
Key Producer Metrics (kafka.producer:type=producer-metrics):

┌──────────────────────────┬──────────────────────────────────┐
│ Metric                   │ Description                      │
├──────────────────────────┼──────────────────────────────────┤
│ record-send-rate         │ Records sent per second          │
│ record-error-rate        │ Records that failed per second   │
│ record-retry-rate        │ Records retried per second       │
│ request-latency-avg      │ Average produce request latency  │
│ request-latency-max      │ Max produce request latency      │
│ batch-size-avg           │ Average batch size in bytes      │
│ buffer-available-bytes   │ Free memory in producer buffer   │
│ buffer-total-bytes       │ Total producer buffer memory     │
│ bufferpool-wait-ratio    │ Time spent waiting for buffer    │
│ compression-rate-avg     │ Average compression ratio        │
│ record-queue-time-avg    │ Time records wait in buffer      │
│ records-per-request-avg  │ Records per produce request      │
└──────────────────────────┴──────────────────────────────────┘

Critical Alerts:
  record-error-rate > 0     → Investigate send failures
  bufferpool-wait-ratio > 0 → Buffer full, backpressure
  buffer-available-bytes < 10% → Risk of buffer overflow
```

---

## Consumer Client Metrics

```
Key Consumer Metrics (kafka.consumer:type=consumer-fetch-manager-metrics):

┌──────────────────────────┬──────────────────────────────────┐
│ Metric                   │ Description                      │
├──────────────────────────┼──────────────────────────────────┤
│ records-consumed-rate    │ Records consumed per second      │
│ bytes-consumed-rate      │ Bytes consumed per second        │
│ records-lag              │ Number of messages behind        │
│ records-lag-max          │ Max lag across all partitions    │
│ fetch-latency-avg        │ Average fetch request latency    │
│ fetch-rate               │ Fetch requests per second        │
│ records-per-request-avg  │ Records returned per fetch       │
│ fetch-size-avg           │ Average fetch response size      │
│ commit-rate              │ Offset commits per second        │
│ commit-latency-avg       │ Average commit latency           │
│ rebalance-rate-per-hour  │ Rebalances per hour              │
│ last-rebalance-seconds-ago│ Time since last rebalance       │
└──────────────────────────┴──────────────────────────────────┘

Critical Alerts:
  records-lag-max growing    → Consumer falling behind
  commit-rate = 0            → Consumer stalled
  rebalance-rate > 5/hour   → Unstable consumer group
```

---

## JMX Exporter for Prometheus

### JMX Exporter Configuration

```yaml
# jmx-exporter-config.yml
lowercaseOutputName: true
lowercaseOutputLabelNames: true

rules:
  # Broker metrics
  - pattern: kafka.server<type=BrokerTopicMetrics, name=(MessagesInPerSec|BytesInPerSec|BytesOutPerSec)><>(Count|OneMinuteRate)
    name: kafka_server_broker_topic_metrics_$1_$2
    type: GAUGE

  - pattern: kafka.server<type=ReplicaManager, name=(UnderReplicatedPartitions|IsrShrinksPerSec|IsrExpandsPerSec)><>(Value|Count)
    name: kafka_server_replica_manager_$1_$2
    type: GAUGE

  # Controller metrics
  - pattern: kafka.controller<type=KafkaController, name=(ActiveControllerCount|OfflinePartitionsCount)><>Value
    name: kafka_controller_$1
    type: GAUGE

  # Request metrics
  - pattern: kafka.network<type=RequestMetrics, name=TotalTimeMs, request=(.+)><>(Mean|99thPercentile|Count)
    name: kafka_network_request_total_time_ms_$2
    labels:
      request: $1
    type: GAUGE

  # Consumer lag
  - pattern: kafka.consumer<type=consumer-fetch-manager-metrics, client-id=(.+)><>records-lag-max
    name: kafka_consumer_records_lag_max
    labels:
      client_id: $1
    type: GAUGE
```

### Broker Startup with JMX Exporter

```bash
# Add JMX Exporter agent to Kafka broker
KAFKA_OPTS="-javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=7071:/opt/jmx_exporter/config.yml"
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Monitoring only throughput | Miss replication issues | Monitor UnderReplicatedPartitions |
| Ignoring producer buffer metrics | Silent data loss risk | Alert on buffer-available-bytes |
| Not tracking GC metrics | Unexplained latency spikes | Monitor GC pause time and frequency |
| Only monitoring averages | Miss p99 outliers | Always track percentiles (p95, p99) |
| Too many metrics | Dashboard overload | Focus on the critical few per tier |
| Not correlating metrics | Miss root causes | Overlay related metrics on same graph |

---

## Best Practices

1. **Start with Tier 1 metrics** — UnderReplicatedPartitions, OfflinePartitions, ActiveController.
2. **Track percentiles, not averages** — p99 matters more than mean.
3. **Correlate broker + client metrics** — latency spike on broker = timeout on producer.
4. **Use JMX Exporter + Prometheus** — standard, widely supported.
5. **Set up pre-built Grafana dashboards** — community dashboards are excellent.
6. **Monitor disk I/O** — Kafka is disk-heavy; I/O saturation kills performance.
7. **Track buffer metrics on producers** — early warning for backpressure.
8. **Alert on ISR shrink rate** — precursor to data loss scenarios.

---

## Interview Questions

### Q1: What are the three most critical Kafka broker metrics?

**Answer**: (1) **UnderReplicatedPartitions**: Should always be 0. Non-zero means a follower is behind the leader, risking data loss if the leader fails. (2) **OfflinePartitionsCount**: Should always be 0. Non-zero means partitions are unavailable for reads/writes. (3) **ActiveControllerCount**: Should always be exactly 1 per cluster. 0 means no controller (cluster can't handle leader elections). >1 means split-brain.

### Q2: A producer is reporting high `bufferpool-wait-ratio`. What does this mean and how do you fix it?

**Answer**: `bufferpool-wait-ratio > 0` means the producer's in-memory buffer is full and send threads are blocked waiting for space. This indicates the producer is generating records faster than they can be sent to Kafka. Fixes: (1) Increase `buffer.memory` (more buffer space). (2) Increase `batch.size` and `linger.ms` (bigger, less frequent batches). (3) Enable compression (smaller messages). (4) Increase broker throughput (more partitions, faster disks). (5) Scale to multiple producer instances.

### Q3: How do you export Kafka JMX metrics to Prometheus?

**Answer**: Use the Prometheus JMX Exporter, which runs as a Java agent alongside the Kafka broker. Configure it with a YAML file that maps JMX MBean patterns to Prometheus metric names. The agent exposes an HTTP endpoint (e.g., port 7071) that Prometheus scrapes. For client-side metrics (producer/consumer), use Spring Boot Actuator with Micrometer, which natively exports Kafka client metrics to Prometheus format.

---

*Next: [04-spring-boot-actuator.md](./04-spring-boot-actuator.md) - Spring Boot Actuator for Kafka*

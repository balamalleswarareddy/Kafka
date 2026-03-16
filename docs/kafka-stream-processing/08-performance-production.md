# Kafka Streams Performance and Production Guide

## Table of Contents
1. [Performance Tuning](#performance-tuning)
2. [State Store Performance](#state-store-performance)
3. [RocksDB Tuning](#rocksdb-tuning)
4. [Exactly-Once in Streams](#exactly-once)
5. [Standby Replicas](#standby-replicas)
6. [Graceful Shutdown](#graceful-shutdown)
7. [Production Checklist](#production-checklist)
8. [Interview Questions](#interview-questions)

---

## Performance Tuning

```
Key Performance Settings:
┌──────────────────────────────────────────────────────────┐
│ Setting                        │ Default │ Tuning        │
│───────────────────────────────│────────│──────────────│
│ num.stream.threads             │ 1       │ Match CPU cores│
│ cache.max.bytes.buffering      │ 10MB    │ 50-100MB      │
│ commit.interval.ms             │ 30000   │ 100-1000      │
│ poll.ms                        │ 100     │ 10-100        │
│ buffered.records.per.partition │ 1000    │ 1000-10000    │
│ state.dir                      │ /tmp    │ SSD path      │
│ num.standby.replicas           │ 0       │ 1-2           │
└──────────────────────────────────────────────────────────┘

Record Cache:
  cache.max.bytes.buffering controls in-memory caching
  Higher values = fewer writes to state store and changelog
  But higher memory usage and potential data loss window
  
  Example: 10 updates to same key within cache window
  Without cache: 10 state store writes + 10 changelog records
  With cache: 1 state store write + 1 changelog record (latest wins)
```

---

## State Store Performance

```
State Store I/O Pattern:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Reads: RocksDB → Memory (block cache) → App              │
│  Writes: App → RocksDB memtable → SST files → Disk       │
│                                                           │
│  Performance tips:                                        │
│  1. Use SSD for state.dir (10-100x faster than HDD)       │
│  2. Increase RocksDB block cache for read-heavy workloads │
│  3. Use cache.max.bytes.buffering to reduce write amp      │
│  4. Monitor disk I/O during state store rebuilds          │
│                                                           │
│  State Store Sizing:                                      │
│  Total state = num_unique_keys * avg_value_size            │
│  Example: 10M keys * 1KB value = 10GB state               │
│  Each instance: 10GB / num_instances                      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Exactly-Once in Streams

```java
// EOS v2 (Kafka 2.5+, recommended)
props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, 
    StreamsConfig.EXACTLY_ONCE_V2);

// What EOS v2 does:
// 1. Uses transactional producer for output and changelog
// 2. Commits consumer offsets within the transaction
// 3. State store updates are atomic with output
// 4. One producer per task (v1) → one per thread (v2, more efficient)

// Performance impact:
// ~10-20% throughput reduction vs at_least_once
// Higher latency due to transaction commits
// Recommended for financial/critical data processing
```

---

## Standby Replicas

```
Standby Replicas for Fast Recovery:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  num.standby.replicas = 1                                 │
│                                                           │
│  Instance A (active):          Instance B (standby):      │
│  ┌───────────────┐            ┌───────────────┐          │
│  │ Task T1       │            │ Task T1       │          │
│  │ State Store   │───────────►│ Standby Store │          │
│  │ (processing)  │  changelog │ (replaying)   │          │
│  └───────────────┘            └───────────────┘          │
│                                                           │
│  If Instance A fails:                                     │
│  Instance B has warm state → starts immediately            │
│  Without standby: rebuild from changelog (minutes-hours)  │
│  With standby: near-instant failover                      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Production Checklist

```
Kafka Streams Production Checklist:
┌──────────────────────────────────────────────────────────┐
│ [ ] Set application.id uniquely per application           │
│ [ ] Use SSD for state.dir                                 │
│ [ ] Configure num.stream.threads based on CPU             │
│ [ ] Set num.standby.replicas=1 for fast recovery          │
│ [ ] Enable EOS v2 for critical data                       │
│ [ ] Configure proper deserialization error handler         │
│ [ ] Set uncaught exception handler                        │
│ [ ] Monitor consumer lag on input topics                  │
│ [ ] Monitor state store size and disk usage               │
│ [ ] Plan partition count for desired parallelism          │
│ [ ] Test state store recovery in staging                  │
│ [ ] Implement health check endpoint                       │
│ [ ] Set up Prometheus/Grafana monitoring                  │
│ [ ] Configure cache.max.bytes.buffering                   │
│ [ ] Use persistent volumes in Kubernetes                  │
└──────────────────────────────────────────────────────────┘
```

---

## Interview Questions

### Q1: How would you deploy and scale Kafka Streams in production?

**Answer:**
Deploy as standard JVM applications (JAR or Docker/Kubernetes). Scale by running multiple instances with the same `application.id` — tasks are automatically distributed. Maximum parallelism equals input partition count. Use `num.stream.threads` for per-instance parallelism. Enable `num.standby.replicas=1` for fast failover. Use persistent SSD storage for state directories. Monitor via JMX metrics with Prometheus/Grafana.

### Q2: What are standby replicas and why are they important?

**Answer:**
Standby replicas maintain copies of state stores by replaying changelog topics. When an active task fails, the standby can take over almost immediately without rebuilding state from scratch. Without standbys, recovery requires replaying the entire changelog (potentially hours for large state stores). `num.standby.replicas=1` is recommended for production to minimize failover time.

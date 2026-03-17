# Kafka Monitoring Overview

## Table of Contents
1. [Introduction](#introduction)
2. [What to Monitor](#what-to-monitor)
3. [Metrics Hierarchy](#metrics-hierarchy)
4. [The Four Golden Signals](#golden-signals)
5. [Monitoring Architecture](#monitoring-architecture)
6. [Key Dashboards](#key-dashboards)
7. [Alert Strategy](#alert-strategy)
8. [Tools Landscape](#tools-landscape)
9. [Common Mistakes](#common-mistakes)
10. [Best Practices](#best-practices)
11. [Interview Questions](#interview-questions)

---

## Introduction

Monitoring Kafka in production is essential for maintaining system health, detecting issues before they impact users, and optimizing performance. A well-designed monitoring strategy covers broker health, producer/consumer metrics, topic-level statistics, and application-level observability.

---

## What to Monitor

```
Kafka Monitoring Layers:

Layer 1: INFRASTRUCTURE
  ├── Broker health (up/down, CPU, memory, disk)
  ├── Network (throughput, errors, latency)
  ├── Disk (usage, I/O throughput, latency)
  └── JVM (heap, GC pauses, threads)

Layer 2: KAFKA CLUSTER
  ├── Broker metrics (requests/sec, ISR, under-replicated)
  ├── Topic metrics (message rate, byte rate, partition count)
  ├── Controller (active controller, leader elections)
  └── ZooKeeper/KRaft (session expirations, latency)

Layer 3: CLIENTS
  ├── Producer (send rate, error rate, latency, buffer usage)
  ├── Consumer (consumption rate, lag, commit rate)
  └── Consumer groups (rebalance rate, state)

Layer 4: APPLICATION
  ├── Business metrics (orders/sec, payment success rate)
  ├── Error rates (by type, by topic)
  ├── Processing latency (end-to-end)
  └── Dead letter topic size
```

---

## Metrics Hierarchy

```
Priority-Based Monitoring:

P0 — CRITICAL (Page immediately):
  ┌─────────────────────────────────────────────┐
  │ • Under-replicated partitions > 0           │
  │ • Offline partitions > 0                    │
  │ • Consumer lag growing continuously         │
  │ • Broker down                               │
  │ • Disk > 85% full                           │
  │ • No active controller                      │
  └─────────────────────────────────────────────┘

P1 — WARNING (Alert, respond within 1 hour):
  ┌─────────────────────────────────────────────┐
  │ • Consumer lag above threshold              │
  │ • Producer error rate > 1%                  │
  │ • GC pause > 200ms                          │
  │ • ISR shrink rate increasing                │
  │ • Request latency p99 > 100ms               │
  │ • DLT messages > 0                          │
  └─────────────────────────────────────────────┘

P2 — INFORMATIONAL (Review daily):
  ┌─────────────────────────────────────────────┐
  │ • Message rate trends                       │
  │ • Partition balance across brokers          │
  │ • Consumer group rebalance frequency        │
  │ • Topic growth rate                         │
  │ • Schema registry schema count              │
  └─────────────────────────────────────────────┘
```

---

## The Four Golden Signals

```
Google SRE's Four Golden Signals applied to Kafka:

1. LATENCY
   - Producer send latency (time from send() to ack)
   - Consumer processing latency (time from produce to consume)
   - End-to-end latency (HTTP request → Kafka → processed)
   - Request latency on brokers

2. TRAFFIC
   - Messages per second (in/out per broker, topic, partition)
   - Bytes per second (in/out)
   - Requests per second (produce, fetch, metadata)
   - Consumer poll rate

3. ERRORS
   - Producer send errors (by type: timeout, serialization)
   - Consumer processing errors (by type)
   - Broker request errors (auth, quota, corruption)
   - Dead letter topic message count
   - Under-replicated partitions (replication errors)

4. SATURATION
   - Disk usage per broker (% full)
   - Network bandwidth utilization
   - Producer buffer memory usage
   - Consumer fetch buffer utilization
   - Request queue size on brokers
   - Thread pool utilization
```

---

## Monitoring Architecture

```
Production Monitoring Stack:

┌──────────┐  JMX    ┌──────────────┐  scrape  ┌────────────┐
│  Kafka   │────────►│  JMX         │─────────►│ Prometheus │
│  Brokers │  metrics│  Exporter    │          │            │
└──────────┘         └──────────────┘          └─────┬──────┘
                                                     │
┌──────────┐ Micrometer┌──────────────┐  scrape      │
│  Spring  │──────────►│  /actuator/  │──────────────┤
│  Apps    │           │  prometheus  │              │
└──────────┘           └──────────────┘              │
                                                     │
┌──────────┐  export  ┌──────────────┐               │
│  Burrow  │─────────►│ Consumer Lag │───────────────┤
│          │          │ Metrics      │               │
└──────────┘          └──────────────┘               │
                                                     ▼
                                              ┌────────────┐
                                              │  Grafana   │
                                              │ Dashboards │
                                              └─────┬──────┘
                                                    │
                                              ┌─────▼──────┐
                                              │ Alerting   │
                                              │ (PagerDuty,│
                                              │  Slack)    │
                                              └────────────┘
```

---

## Key Dashboards

### Broker Health Dashboard

```
┌─────────────────────────────────────────────────────────────┐
│                    BROKER HEALTH                            │
├──────────────────┬──────────────────┬───────────────────────┤
│ Active Brokers   │ Under-Replicated │ Offline Partitions    │
│   [3/3] ✓        │   [0] ✓          │   [0] ✓              │
├──────────────────┴──────────────────┴───────────────────────┤
│                                                             │
│ Messages In/Sec         Bytes In/Sec         Disk Usage     │
│ ████████ 45,000/s      ████████ 120 MB/s    ████░░ 62%    │
│                                                             │
│ Request Latency (p99)   ISR Shrink Rate     GC Pause Time  │
│ ██░░░░░░ 15ms          ██░░░░░░ 0/min      █░░░░░░ 12ms  │
│                                                             │
│ Network In/Out          CPU Usage            JVM Heap       │
│ ████████ 250 Mbps      ███░░░░░ 35%        ████░░░ 4.2GB  │
└─────────────────────────────────────────────────────────────┘
```

### Consumer Lag Dashboard

```
┌─────────────────────────────────────────────────────────────┐
│                   CONSUMER LAG                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│ Group: payment-service                                      │
│ ┌─────────────┬──────────┬───────┬─────────┬──────────┐    │
│ │ Topic       │ Partition│ Lag   │ Rate    │ ETA      │    │
│ ├─────────────┼──────────┼───────┼─────────┼──────────┤    │
│ │ order.events│    0     │  120  │ 500/s   │ < 1s     │    │
│ │ order.events│    1     │   45  │ 480/s   │ < 1s     │    │
│ │ order.events│    2     │ 15000 │  10/s   │ 25 min   │    │
│ └─────────────┴──────────┴───────┴─────────┴──────────┘    │
│                                                  ⚠ ALERT   │
│ Partition 2 lag is growing — possible slow consumer         │
│                                                             │
│ Group: analytics-service                                    │
│ Total lag: 250,000 — [ACCEPTABLE for batch processing]      │
│                                                             │
│ Group: notification-service                                 │
│ Total lag: 0 — [HEALTHY]                                    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## Alert Strategy

```
Alert Severity Levels:

CRITICAL (Page on-call engineer immediately):
  • Under-replicated partitions > 0 for > 5 minutes
  • Offline partitions > 0
  • All brokers in a cluster down
  • Consumer lag growing for > 15 minutes
  • Disk usage > 90%
  • No active controller for > 30 seconds

WARNING (Slack notification, respond within 1 hour):
  • Consumer lag above static threshold
  • Producer error rate > 1% for > 5 minutes
  • GC pauses > 500ms
  • ISR shrink events > 5/minute
  • DLT topic receiving messages
  • Broker CPU > 80% sustained

INFORMATIONAL (Review in daily standup):
  • Consumer group rebalance occurred
  • New topic created
  • Schema registered/updated
  • Partition reassignment completed
```

---

## Tools Landscape

```
┌────────────────────┬──────────────────────────────────────────┐
│ Tool               │ Purpose                                  │
├────────────────────┼──────────────────────────────────────────┤
│ Prometheus         │ Metrics collection and storage           │
│ Grafana            │ Dashboards and visualization             │
│ Burrow (LinkedIn)  │ Consumer lag monitoring                  │
│ AKHQ               │ Kafka cluster management UI              │
│ Kafdrop            │ Lightweight Kafka web UI                 │
│ Confluent C3       │ Confluent Control Center (commercial)    │
│ Datadog            │ Full observability platform              │
│ New Relic          │ APM + Kafka monitoring                   │
│ Lenses.io          │ Kafka ops platform                       │
│ JMX Exporter       │ Export Kafka JMX to Prometheus           │
│ Micrometer         │ Application metrics (Spring Boot)        │
│ OpenTelemetry      │ Distributed tracing                      │
└────────────────────┴──────────────────────────────────────────┘
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| No consumer lag monitoring | Silent processing delays | Set up Burrow or custom lag metrics |
| Alert on every lag spike | Alert fatigue | Use rate-of-change alerts |
| Not monitoring DLT | Silent data loss | Alert on any DLT message |
| Only monitoring brokers | Miss client-side issues | Monitor producers + consumers too |
| Too many alerts | Alert fatigue, ignored alerts | Prioritize P0/P1/P2 levels |
| No end-to-end latency tracking | Missed SLA breaches | Track produce-to-consume latency |

---

## Best Practices

1. **Monitor all four golden signals** — latency, traffic, errors, saturation.
2. **Consumer lag is your #1 metric** — it tells you if processing is keeping up.
3. **Use rate-of-change for lag alerts** — alert on growing lag, not absolute value.
4. **Monitor DLT topics** — any message there is a potential data integrity issue.
5. **Set up dashboards before going to prod** — don't wait for the first incident.
6. **Test your alerts** — simulate failures to verify alerts fire correctly.
7. **Track end-to-end latency** — from HTTP request to Kafka processing completion.
8. **Automate runbooks** — link alerts to runbook URLs for quick resolution.

---

## Interview Questions

### Q1: What is the most important metric to monitor in a Kafka consumer application?

**Answer**: Consumer lag — the difference between the latest offset in the partition and the consumer's committed offset. Growing lag means the consumer can't keep up with the production rate. It directly impacts data freshness and can indicate: slow processing logic, insufficient consumer instances, downstream dependency issues, or resource constraints. Monitor both absolute lag and the rate of change (growing vs stable).

### Q2: How would you set up monitoring for a new Kafka-based microservice?

**Answer**: (1) **Broker monitoring**: JMX Exporter → Prometheus → Grafana for cluster health. (2) **Consumer lag**: Burrow or custom Prometheus metrics. (3) **Application metrics**: Spring Boot Actuator + Micrometer → Prometheus for processing rates, error rates, latency. (4) **Distributed tracing**: OpenTelemetry for end-to-end request tracing through Kafka. (5) **Alerting**: Prometheus AlertManager for P0/P1 alerts to PagerDuty/Slack. (6) **DLT monitoring**: Alert on any message in dead letter topics.

### Q3: How do you distinguish between a slow consumer and a traffic spike?

**Answer**: Compare production rate vs consumption rate. If production rate increased but consumption rate stayed the same, it's a traffic spike — add more consumer instances. If production rate is stable but consumption rate dropped, it's a slow consumer — investigate processing logic, downstream dependencies, or resource constraints. Use Grafana to overlay both metrics on the same dashboard.

---

*Next: [02-consumer-lag-monitoring.md](./02-consumer-lag-monitoring.md) - Consumer Lag Monitoring*

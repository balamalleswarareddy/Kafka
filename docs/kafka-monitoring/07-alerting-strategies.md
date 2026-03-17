# Alerting Strategies for Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Alerting Philosophy](#alerting-philosophy)
3. [Alert Severity Levels](#severity-levels)
4. [Broker Alerts](#broker-alerts)
5. [Consumer Alerts](#consumer-alerts)
6. [Producer Alerts](#producer-alerts)
7. [Application-Level Alerts](#application-alerts)
8. [Prometheus AlertManager Configuration](#alertmanager)
9. [Alert Routing](#alert-routing)
10. [Runbooks](#runbooks)
11. [Common Mistakes](#common-mistakes)
12. [Best Practices](#best-practices)
13. [Interview Questions](#interview-questions)

---

## Introduction

Effective alerting is the difference between catching issues before users notice and being woken at 3 AM because a dashboard nobody watches turned red 6 hours ago. This chapter covers a practical alerting strategy for Kafka systems.

---

## Alerting Philosophy

```
The Goal: Alert on SYMPTOMS, not causes.

SYMPTOMS (alert on these):
  ✓ "Orders are not being processed" (consumer lag growing)
  ✓ "Payment processing error rate > 1%" (business impact)
  ✓ "End-to-end latency > 5 seconds" (SLA breach)

CAUSES (don't alert on these directly):
  ✗ "CPU at 80%" (so what? Is anything broken?)
  ✗ "GC pause 200ms" (did it affect latency?)
  ✗ "Disk at 70%" (plenty of room)

Rules:
  1. Every alert must be ACTIONABLE
  2. If you can't do anything about it at 3 AM, it's not a page
  3. If it's not urgent, it's a Slack notification
  4. If it happens every week, fix the root cause or delete the alert
```

---

## Alert Severity Levels

```
┌────────────┬────────────────┬──────────────────┬────────────────┐
│ Severity   │ Response Time  │ Channel          │ Example        │
├────────────┼────────────────┼──────────────────┼────────────────┤
│ P0:CRITICAL│ 5 minutes      │ PagerDuty (page) │ Data loss risk │
│            │                │                  │ System down    │
├────────────┼────────────────┼──────────────────┼────────────────┤
│ P1:HIGH    │ 30 minutes     │ PagerDuty (page) │ SLA breach     │
│            │                │ + Slack          │ Growing lag    │
├────────────┼────────────────┼──────────────────┼────────────────┤
│ P2:MEDIUM  │ 4 hours        │ Slack + Email    │ Elevated errors│
│            │                │                  │ Degraded perf  │
├────────────┼────────────────┼──────────────────┼────────────────┤
│ P3:LOW     │ Next business  │ Slack + Ticket   │ Capacity trend │
│            │ day            │                  │ Minor issue    │
└────────────┴────────────────┴──────────────────┴────────────────┘
```

---

## Broker Alerts

```yaml
# Prometheus alert rules for Kafka brokers
groups:
  - name: kafka-broker-alerts
    rules:

      # P0: Under-replicated partitions
      - alert: KafkaUnderReplicatedPartitions
        expr: kafka_server_replica_manager_under_replicated_partitions > 0
        for: 5m
        labels:
          severity: critical
          team: platform
        annotations:
          summary: "Under-replicated partitions on {{ $labels.instance }}"
          description: "{{ $value }} partitions are under-replicated"
          runbook: "https://wiki/runbooks/kafka-under-replicated"

      # P0: Offline partitions
      - alert: KafkaOfflinePartitions
        expr: kafka_controller_offline_partitions_count > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "{{ $value }} offline partitions!"
          runbook: "https://wiki/runbooks/kafka-offline-partitions"

      # P0: No active controller
      - alert: KafkaNoActiveController
        expr: sum(kafka_controller_active_controller_count) != 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Kafka cluster has no active controller!"

      # P1: Broker down
      - alert: KafkaBrokerDown
        expr: kafka_server_broker_state != 3
        for: 2m
        labels:
          severity: high
        annotations:
          summary: "Kafka broker {{ $labels.instance }} is down"

      # P2: High disk usage
      - alert: KafkaDiskUsageHigh
        expr: node_filesystem_avail_bytes{mountpoint="/kafka"} /
              node_filesystem_size_bytes{mountpoint="/kafka"} < 0.15
        for: 10m
        labels:
          severity: medium
        annotations:
          summary: "Kafka disk < 15% free on {{ $labels.instance }}"
```

---

## Consumer Alerts

```yaml
  - name: kafka-consumer-alerts
    rules:

      # P1: Consumer lag growing
      - alert: KafkaConsumerLagGrowing
        expr: |
          avg_over_time(kafka_consumer_group_lag[15m])
          > 1.1 * avg_over_time(kafka_consumer_group_lag[1h])
          AND kafka_consumer_group_lag > 1000
        for: 15m
        labels:
          severity: high
        annotations:
          summary: "Consumer lag growing: {{ $labels.group }}"
          description: |
            Group {{ $labels.group }} on {{ $labels.topic }}
            has lag {{ $value }} and has been growing for 15+ minutes.
          runbook: "https://wiki/runbooks/kafka-consumer-lag"

      # P0: Consumer stalled
      - alert: KafkaConsumerStalled
        expr: |
          rate(kafka_consumer_group_committed_offset[5m]) == 0
          AND kafka_consumer_group_lag > 0
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Consumer group {{ $labels.group }} is STALLED"
          description: "Committed offset not moving but lag > 0"

      # P1: Consumer lag approaching retention
      - alert: KafkaConsumerLagNearRetention
        expr: |
          kafka_consumer_group_lag / kafka_topic_message_rate_per_sec
          > kafka_topic_retention_seconds * 0.8
        for: 30m
        labels:
          severity: high
        annotations:
          summary: "Consumer lag approaching retention limit!"
          description: "Risk of DATA LOSS if lag continues growing"

      # P2: Frequent rebalances
      - alert: KafkaFrequentRebalances
        expr: |
          increase(kafka_consumer_group_rebalances_total[1h]) > 5
        for: 10m
        labels:
          severity: medium
        annotations:
          summary: "Frequent consumer rebalances: {{ $labels.group }}"
```

---

## Producer Alerts

```yaml
  - name: kafka-producer-alerts
    rules:

      # P1: Producer errors
      - alert: KafkaProducerErrors
        expr: |
          rate(kafka_producer_record_error_total[5m])
          / rate(kafka_producer_record_send_total[5m]) > 0.01
        for: 5m
        labels:
          severity: high
        annotations:
          summary: "Producer error rate > 1%"
          description: "{{ $labels.client_id }} has {{ $value | humanizePercentage }} error rate"

      # P2: Producer buffer full
      - alert: KafkaProducerBufferFull
        expr: |
          kafka_producer_buffer_available_bytes
          / kafka_producer_buffer_total_bytes < 0.1
        for: 5m
        labels:
          severity: medium
        annotations:
          summary: "Producer buffer < 10% available"
          description: "Risk of message loss if buffer fills completely"
```

---

## Application-Level Alerts

```yaml
  - name: kafka-application-alerts
    rules:

      # P1: DLT receiving messages
      - alert: KafkaDeadLetterMessages
        expr: increase(kafka_dlt_messages_total[5m]) > 0
        for: 1m
        labels:
          severity: high
        annotations:
          summary: "Messages going to Dead Letter Topic"
          description: "{{ $value }} messages sent to DLT in last 5 minutes"
          runbook: "https://wiki/runbooks/kafka-dlt-messages"

      # P1: End-to-end latency SLA breach
      - alert: KafkaE2ELatencyHigh
        expr: |
          histogram_quantile(0.99,
            rate(kafka_e2e_latency_seconds_bucket[5m])) > 5
        for: 10m
        labels:
          severity: high
        annotations:
          summary: "E2E latency p99 > 5 seconds"
          description: "Processing is taking longer than SLA allows"

      # P2: Processing error rate elevated
      - alert: KafkaProcessingErrors
        expr: |
          rate(kafka_events_processed_total{status="error"}[5m])
          / rate(kafka_events_processed_total[5m]) > 0.005
        for: 10m
        labels:
          severity: medium
        annotations:
          summary: "Event processing error rate > 0.5%"
```

---

## Runbooks

```
Every P0/P1 alert MUST have a linked runbook.

Runbook Template:

┌─────────────────────────────────────────────────────────┐
│ RUNBOOK: Consumer Lag Growing                           │
├─────────────────────────────────────────────────────────┤
│                                                         │
│ ALERT: KafkaConsumerLagGrowing                          │
│ SEVERITY: P1 (HIGH)                                     │
│                                                         │
│ SYMPTOMS:                                               │
│   - Consumer lag for group X is increasing              │
│   - Processing latency may be elevated                  │
│                                                         │
│ DIAGNOSIS:                                              │
│   1. Check production rate (traffic spike?)             │
│      kafka-consumer-groups.sh --describe --group X      │
│   2. Check consumer health (all instances running?)     │
│      kubectl get pods -l app=consumer-X                 │
│   3. Check downstream dependencies                     │
│      - Database latency                                │
│      - External API health                             │
│   4. Check consumer logs for errors                    │
│      kubectl logs -l app=consumer-X --tail=100         │
│                                                         │
│ REMEDIATION:                                            │
│   1. If traffic spike: Scale consumers                  │
│      kubectl scale deployment consumer-X --replicas=6   │
│   2. If downstream slow: Check dependency, add circuit  │
│      breaker                                           │
│   3. If consumer crash-looping: Check logs, restart     │
│   4. If stalled: Reset offsets (CAUTION - data loss)    │
│                                                         │
│ ESCALATION:                                             │
│   If not resolved in 30 minutes → Escalate to Platform  │
│   team lead.                                           │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Too many alerts | Alert fatigue | Follow symptom-based alerting |
| No runbooks | Slow incident response | Every P0/P1 alert needs a runbook |
| Alert on absolutes not trends | False positives during spikes | Use rate-of-change queries |
| Same alert to everyone | Nobody responds | Route to specific teams |
| No alert testing | Alerts don't fire when needed | Test alerts with chaos engineering |
| Missing DLT alerts | Silent data loss | Always alert on DLT messages |

---

## Best Practices

1. **Every alert must be actionable** — if you can't act on it, remove it.
2. **Link runbooks to every P0/P1 alert** — reduce MTTR.
3. **Use rate-of-change** — not absolute values for most alerts.
4. **Route alerts to the right team** — broker alerts → platform, consumer alerts → app team.
5. **Test your alerts** — use chaos engineering to verify they fire.
6. **Review alerts monthly** — remove noisy ones, add missing ones.
7. **Distinguish pages from notifications** — not everything is urgent.
8. **Track alert metrics** — alert frequency, MTTA, MTTR.

---

## Interview Questions

### Q1: How do you design an alerting strategy that avoids alert fatigue?

**Answer**: (1) Alert on symptoms not causes — "orders not processing" not "CPU high". (2) Every alert must be actionable — can someone do something right now? (3) Severity levels with appropriate channels — only page for P0/P1. (4) Use rate-of-change instead of absolute thresholds — reduces false positives. (5) Review alerts monthly — remove alerts that fire weekly without action. (6) Test alerts with chaos engineering — ensure they fire when needed. (7) Measure alert health: if >50% of alerts are false positives, rethink the strategy.

### Q2: What alerts would you set up for a new Kafka consumer service?

**Answer**: (1) **P0**: Consumer stalled (committed offset not moving). (2) **P1**: Consumer lag growing for >15 minutes. (3) **P1**: DLT receiving messages. (4) **P1**: E2E latency p99 > SLA threshold. (5) **P2**: Processing error rate > 0.5%. (6) **P2**: Frequent rebalances (>5/hour). Each alert linked to a runbook with diagnosis steps and remediation actions.

---

*Next: [08-troubleshooting-guide.md](./08-troubleshooting-guide.md) - Troubleshooting Guide*

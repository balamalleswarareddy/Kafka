# Micrometer Integration for Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Micrometer Basics](#micrometer-basics)
3. [Auto-Configured Kafka Metrics](#auto-configured-metrics)
4. [Custom Kafka Metrics](#custom-metrics)
5. [Prometheus Export](#prometheus-export)
6. [Grafana Dashboard Setup](#grafana-setup)
7. [SLO/SLI Definition](#slo-sli)
8. [Common Mistakes](#common-mistakes)
9. [Best Practices](#best-practices)
10. [Interview Questions](#interview-questions)

---

## Introduction

Micrometer is the metrics facade for Spring Boot — similar to SLF4J for logging but for metrics. It provides a vendor-neutral API for recording metrics that can be exported to Prometheus, Datadog, CloudWatch, and many other monitoring systems. Spring Kafka automatically registers Kafka client metrics with Micrometer.

---

## Micrometer Basics

```
Micrometer Metric Types:

Counter:  A value that only goes up (total requests, errors)
  counter.increment()

Gauge:    A value that can go up and down (active connections, queue size)
  Gauge.builder("name", obj, Obj::getValue)

Timer:    Measures duration and count (request latency)
  timer.record(Duration.ofMillis(45))

Distribution Summary:  Like Timer but for non-time values (message sizes)
  summary.record(1024)  // bytes

Long Task Timer:  For long-running tasks still in progress
  LongTaskTimer.builder("task").register(registry)
```

---

## Auto-Configured Kafka Metrics

```
Spring Kafka + Micrometer auto-registers these metrics:

PRODUCER METRICS (prefix: kafka.producer.):
  ┌─────────────────────────────────────┬──────────────┐
  │ Metric                              │ Type         │
  ├─────────────────────────────────────┼──────────────┤
  │ kafka.producer.record.send.total    │ Counter      │
  │ kafka.producer.record.error.total   │ Counter      │
  │ kafka.producer.record.retry.total   │ Counter      │
  │ kafka.producer.request.latency.avg  │ Gauge        │
  │ kafka.producer.request.latency.max  │ Gauge        │
  │ kafka.producer.batch.size.avg       │ Gauge        │
  │ kafka.producer.buffer.available.bytes│ Gauge       │
  │ kafka.producer.buffer.total.bytes   │ Gauge        │
  │ kafka.producer.compression.rate.avg │ Gauge        │
  └─────────────────────────────────────┴──────────────┘

CONSUMER METRICS (prefix: kafka.consumer.):
  ┌─────────────────────────────────────┬──────────────┐
  │ kafka.consumer.records.consumed.total│ Counter     │
  │ kafka.consumer.bytes.consumed.total  │ Counter     │
  │ kafka.consumer.records.lag           │ Gauge       │
  │ kafka.consumer.records.lag.max       │ Gauge       │
  │ kafka.consumer.fetch.latency.avg     │ Gauge       │
  │ kafka.consumer.commit.rate           │ Gauge       │
  │ kafka.consumer.commit.latency.avg    │ Gauge       │
  └─────────────────────────────────────┴──────────────┘

LISTENER METRICS (prefix: spring.kafka.listener.):
  ┌─────────────────────────────────────┬──────────────┐
  │ spring.kafka.listener.seconds.count │ Counter      │
  │ spring.kafka.listener.seconds.sum   │ Timer        │
  │ spring.kafka.listener.seconds.max   │ Gauge        │
  └─────────────────────────────────────┴──────────────┘
```

---

## Custom Kafka Metrics

### Event Processing Metrics

```java
@Component
public class KafkaEventMetrics {

    private final MeterRegistry registry;

    // Counters by event type
    private final Map<String, Counter> eventCounters =
        new ConcurrentHashMap<>();

    // Timer for processing duration
    private final Timer processingTimer;

    // Gauge for DLT size
    private final AtomicLong dltSize = new AtomicLong(0);

    public KafkaEventMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.processingTimer = Timer.builder("kafka.event.processing.duration")
            .description("Time to process a Kafka event")
            .publishPercentiles(0.5, 0.95, 0.99)
            .publishPercentileHistogram()
            .register(registry);

        Gauge.builder("kafka.dlt.pending.messages", dltSize, AtomicLong::get)
            .description("Number of messages in dead letter topics")
            .register(registry);
    }

    public void recordEvent(String eventType, Duration duration,
            boolean success) {
        // Count by event type
        eventCounters.computeIfAbsent(eventType,
            type -> Counter.builder("kafka.events.processed")
                .tag("event_type", type)
                .tag("status", "success")
                .register(registry))
            .increment();

        // Record processing time
        processingTimer.record(duration);

        if (!success) {
            Counter.builder("kafka.events.processed")
                .tag("event_type", eventType)
                .tag("status", "error")
                .register(registry)
                .increment();
        }
    }

    public void updateDltSize(long size) {
        dltSize.set(size);
    }
}
```

### End-to-End Latency Tracking

```java
@Component
public class EndToEndLatencyTracker {

    private final Timer e2eLatencyTimer;

    public EndToEndLatencyTracker(MeterRegistry registry) {
        this.e2eLatencyTimer = Timer.builder("kafka.e2e.latency")
            .description("End-to-end latency from produce to consume")
            .publishPercentiles(0.5, 0.95, 0.99, 0.999)
            .publishPercentileHistogram()
            .sla(
                Duration.ofMillis(100),
                Duration.ofMillis(500),
                Duration.ofSeconds(1),
                Duration.ofSeconds(5))
            .register(registry);
    }

    public void recordLatency(ConsumerRecord<?, ?> record) {
        long produceTimestamp = record.timestamp();
        long consumeTimestamp = System.currentTimeMillis();
        Duration latency = Duration.ofMillis(
            consumeTimestamp - produceTimestamp);

        e2eLatencyTimer.record(latency);
    }
}
```

---

## Prometheus Export

```
Prometheus scrape endpoint: GET /actuator/prometheus

Sample output:

# HELP kafka_producer_record_send_total Total records sent
# TYPE kafka_producer_record_send_total counter
kafka_producer_record_send_total{client_id="producer-1",} 150432.0

# HELP kafka_consumer_records_lag Consumer lag
# TYPE kafka_consumer_records_lag gauge
kafka_consumer_records_lag{client_id="consumer-1",topic="order.events",partition="0",} 45.0
kafka_consumer_records_lag{client_id="consumer-1",topic="order.events",partition="1",} 12.0

# HELP kafka_e2e_latency_seconds End-to-end latency
# TYPE kafka_e2e_latency_seconds histogram
kafka_e2e_latency_seconds_bucket{le="0.1",} 142500.0
kafka_e2e_latency_seconds_bucket{le="0.5",} 149800.0
kafka_e2e_latency_seconds_bucket{le="1.0",} 150200.0
kafka_e2e_latency_seconds_bucket{le="5.0",} 150432.0
kafka_e2e_latency_seconds_bucket{le="+Inf",} 150432.0
kafka_e2e_latency_seconds_count 150432.0
kafka_e2e_latency_seconds_sum 12534.5

# Custom business metrics
# HELP kafka_events_processed_total Events processed by type
# TYPE kafka_events_processed_total counter
kafka_events_processed_total{event_type="OrderCreated",status="success",} 50000.0
kafka_events_processed_total{event_type="OrderCreated",status="error",} 23.0
kafka_events_processed_total{event_type="PaymentReceived",status="success",} 48500.0
```

---

## SLO/SLI Definition

```
Service Level Objectives for Kafka Services:

SLI (Service Level Indicator):
  - Processing latency p99: < 500ms
  - Consumer lag: < 1000 messages
  - Error rate: < 0.1% of messages
  - Availability: > 99.9%

SLO (Service Level Objective):
  "99.9% of order events are processed within 500ms
   of production, with an error rate below 0.1%"

Prometheus Queries for SLO:
  # Processing latency SLI
  histogram_quantile(0.99,
    rate(kafka_e2e_latency_seconds_bucket[5m]))

  # Error rate SLI
  rate(kafka_events_processed_total{status="error"}[5m])
  /
  rate(kafka_events_processed_total[5m])

  # Availability SLI
  1 - (
    sum(rate(kafka_events_processed_total{status="error"}[5m]))
    /
    sum(rate(kafka_events_processed_total[5m]))
  )
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Not enabling Prometheus registry | No metrics export | Add micrometer-registry-prometheus |
| High cardinality tags | Memory/performance issues | Limit tag values (no UUIDs) |
| Missing percentile config | Only averages available | Enable publishPercentiles |
| Not tracking business metrics | Only infra-level visibility | Add custom event counters |
| No SLO definitions | No objective to measure against | Define SLIs and SLOs |

---

## Best Practices

1. **Enable percentile histograms** for latency metrics.
2. **Track business-level metrics** alongside Kafka infrastructure metrics.
3. **Avoid high-cardinality tags** — no user IDs or request IDs in tags.
4. **Define SLOs** — "99.9% of events processed within 500ms."
5. **Use `@Timed` annotation** for quick method-level timing.
6. **Export to Prometheus** — standard for Kubernetes environments.
7. **Build Grafana dashboards** from Micrometer metrics.

---

## Interview Questions

### Q1: What is Micrometer and how does it relate to Kafka monitoring?

**Answer**: Micrometer is a metrics instrumentation library for JVM applications — it's like SLF4J for metrics. Spring Kafka automatically registers all Kafka client metrics (producer send rate, consumer lag, fetch latency, etc.) with Micrometer. You can then export these to any monitoring backend (Prometheus, Datadog, CloudWatch) by adding the appropriate registry dependency. This gives you unified application and Kafka metrics in one place.

### Q2: How would you define an SLO for a Kafka consumer service?

**Answer**: Example SLO: "99.9% of order events are processed within 500ms of production, with an error rate below 0.1%, measured over a rolling 30-day window." SLIs measured via Micrometer: (1) End-to-end latency: `histogram_quantile(0.999, kafka_e2e_latency_seconds_bucket)`. (2) Error rate: `kafka_events_error_total / kafka_events_total`. (3) Create error budgets: 0.1% of monthly events can fail before alerting.

---

*Next: [06-distributed-tracing.md](./06-distributed-tracing.md) - Distributed Tracing*

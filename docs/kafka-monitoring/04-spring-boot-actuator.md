# Spring Boot Actuator for Kafka Monitoring

## Table of Contents
1. [Introduction](#introduction)
2. [Setup](#setup)
3. [Health Indicators](#health-indicators)
4. [Kafka Metrics via Actuator](#kafka-metrics)
5. [Custom Health Checks](#custom-health-checks)
6. [Custom Metrics](#custom-metrics)
7. [Application Properties](#application-properties)
8. [Production Configuration](#production-config)
9. [Common Mistakes](#common-mistakes)
10. [Best Practices](#best-practices)
11. [Interview Questions](#interview-questions)

---

## Introduction

Spring Boot Actuator provides production-ready features for monitoring and managing Spring Kafka applications. Combined with Micrometer, it exposes Kafka producer/consumer metrics in Prometheus format, provides health checks, and integrates with monitoring stacks.

---

## Setup

### Dependencies

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
```

### Configuration

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health, prometheus, metrics, info
  endpoint:
    health:
      show-details: always
      show-components: always
  metrics:
    tags:
      application: ${spring.application.name}
    export:
      prometheus:
        enabled: true
  health:
    kafka:
      enabled: true
```

---

## Health Indicators

```
Actuator Health Endpoint: GET /actuator/health

Response:
{
  "status": "UP",
  "components": {
    "kafka": {
      "status": "UP",
      "details": {
        "clusterId": "abc123",
        "brokerId": "0",
        "nodes": 3
      }
    },
    "db": {
      "status": "UP"
    },
    "diskSpace": {
      "status": "UP",
      "details": {
        "total": 107374182400,
        "free": 53687091200
      }
    }
  }
}

Spring Kafka auto-configures a health indicator that:
  1. Connects to the Kafka cluster
  2. Describes the cluster
  3. Reports UP/DOWN based on connectivity
```

---

## Kafka Metrics via Actuator

```
Actuator exposes all Kafka client metrics:

GET /actuator/prometheus

# Producer metrics
kafka_producer_record_send_total{...} 150432
kafka_producer_record_error_total{...} 3
kafka_producer_request_latency_avg{...} 5.2
kafka_producer_batch_size_avg{...} 16384
kafka_producer_buffer_available_bytes{...} 33554432

# Consumer metrics
kafka_consumer_records_consumed_total{...} 148200
kafka_consumer_records_lag{...} 45
kafka_consumer_fetch_latency_avg{...} 12.3
kafka_consumer_commit_latency_avg{...} 8.1

# Kafka listener metrics
spring_kafka_listener_seconds_count{...} 148200
spring_kafka_listener_seconds_sum{...} 7410.5
spring_kafka_listener_seconds_max{...} 2.5
```

### Key Metrics to Monitor

```
Producer:
  kafka_producer_record_send_total        → Total records sent
  kafka_producer_record_error_total       → Total send errors
  kafka_producer_request_latency_avg      → Avg send latency
  kafka_producer_buffer_available_bytes   → Buffer headroom

Consumer:
  kafka_consumer_records_consumed_total   → Total records consumed
  kafka_consumer_records_lag_max          → Max lag (partitions)
  kafka_consumer_fetch_latency_avg        → Avg fetch latency
  kafka_consumer_commit_rate              → Offset commit rate

Listener:
  spring_kafka_listener_seconds_count     → Messages processed
  spring_kafka_listener_seconds_sum       → Total processing time
  spring_kafka_listener_seconds_max       → Max processing time
```

---

## Custom Health Checks

```java
@Component
public class KafkaConsumerLagHealthIndicator
        implements HealthIndicator {

    private final AdminClient adminClient;
    private final String consumerGroup;
    private final long lagThreshold;

    public KafkaConsumerLagHealthIndicator(
            AdminClient adminClient,
            @Value("${spring.kafka.consumer.group-id}") String group,
            @Value("${kafka.health.lag-threshold:10000}") long threshold) {
        this.adminClient = adminClient;
        this.consumerGroup = group;
        this.lagThreshold = threshold;
    }

    @Override
    public Health health() {
        try {
            Map<TopicPartition, OffsetAndMetadata> offsets =
                adminClient.listConsumerGroupOffsets(consumerGroup)
                    .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);

            long totalLag = 0;
            Map<String, Long> partitionLags = new HashMap<>();

            try (KafkaConsumer<String, String> consumer = createConsumer()) {
                Map<TopicPartition, Long> endOffsets =
                    consumer.endOffsets(offsets.keySet());

                for (var entry : offsets.entrySet()) {
                    long lag = endOffsets.get(entry.getKey())
                        - entry.getValue().offset();
                    totalLag += lag;
                    partitionLags.put(entry.getKey().toString(), lag);
                }
            }

            Health.Builder builder = totalLag > lagThreshold
                ? Health.down() : Health.up();

            return builder
                .withDetail("consumerGroup", consumerGroup)
                .withDetail("totalLag", totalLag)
                .withDetail("lagThreshold", lagThreshold)
                .withDetail("partitionLags", partitionLags)
                .build();

        } catch (Exception e) {
            return Health.down(e)
                .withDetail("consumerGroup", consumerGroup)
                .build();
        }
    }
}
```

---

## Custom Metrics

```java
@Component
@RequiredArgsConstructor
public class OrderProcessingMetrics {

    private final MeterRegistry meterRegistry;

    private Counter ordersProcessed;
    private Counter ordersProcessedErrors;
    private Timer orderProcessingTime;
    private AtomicLong activeProcessing = new AtomicLong(0);

    @PostConstruct
    public void init() {
        ordersProcessed = Counter.builder("orders.processed")
            .description("Number of orders processed from Kafka")
            .tag("type", "success")
            .register(meterRegistry);

        ordersProcessedErrors = Counter.builder("orders.processed")
            .description("Number of order processing errors")
            .tag("type", "error")
            .register(meterRegistry);

        orderProcessingTime = Timer.builder("orders.processing.time")
            .description("Time to process an order event")
            .publishPercentiles(0.5, 0.95, 0.99)
            .register(meterRegistry);

        Gauge.builder("orders.active.processing", activeProcessing,
                AtomicLong::get)
            .description("Orders currently being processed")
            .register(meterRegistry);
    }

    public void recordSuccess(Duration duration) {
        ordersProcessed.increment();
        orderProcessingTime.record(duration);
    }

    public void recordError() {
        ordersProcessedErrors.increment();
    }

    public void startProcessing() {
        activeProcessing.incrementAndGet();
    }

    public void endProcessing() {
        activeProcessing.decrementAndGet();
    }
}

// Usage in consumer
@KafkaListener(topics = "order.events")
public void handleOrder(OrderCreatedEvent event) {
    metrics.startProcessing();
    Instant start = Instant.now();
    try {
        orderService.processOrder(event);
        metrics.recordSuccess(Duration.between(start, Instant.now()));
    } catch (Exception e) {
        metrics.recordError();
        throw e;
    } finally {
        metrics.endProcessing();
    }
}
```

---

## Production Configuration

```yaml
# production application.yml
management:
  server:
    port: 8081  # Separate management port
  endpoints:
    web:
      exposure:
        include: health, prometheus, info
      base-path: /management
  endpoint:
    health:
      show-details: when-authorized
      roles: ACTUATOR_ADMIN
      probes:
        enabled: true  # Kubernetes probes
  metrics:
    tags:
      application: ${spring.application.name}
      environment: ${ENVIRONMENT:unknown}
      region: ${REGION:unknown}
    distribution:
      percentiles:
        all: 0.5, 0.75, 0.95, 0.99
      percentiles-histogram:
        http.server.requests: true
        spring.kafka.listener: true

# Kubernetes probe endpoints:
# /management/health/liveness  → Is app alive?
# /management/health/readiness → Can app accept traffic?
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Exposing actuator publicly | Security risk | Separate port, restrict access |
| Not including Prometheus registry | No metrics export | Add micrometer-registry-prometheus |
| Missing `show-details` config | No health details | Set `show-details: always` |
| Not using custom metrics | Miss business-level monitoring | Add application-specific counters |
| Not tagging metrics | Can't filter by env/app | Add environment, app tags |
| No percentile tracking | Miss p99 outliers | Enable percentiles in config |

---

## Best Practices

1. **Separate management port** — don't expose actuator on the main app port.
2. **Enable Prometheus registry** — standard for modern monitoring stacks.
3. **Add custom business metrics** — processing rate, error rate, latency.
4. **Use percentile histograms** — p50, p95, p99 for latency.
5. **Enable Kubernetes probes** — liveness and readiness checks.
6. **Tag metrics with environment** — filter in dashboards.
7. **Secure actuator endpoints** — require authentication in production.
8. **Monitor actuator itself** — ensure metrics endpoint is responsive.

---

## Interview Questions

### Q1: How does Spring Boot Actuator integrate with Kafka monitoring?

**Answer**: Spring Boot auto-configures: (1) A Kafka health indicator that checks broker connectivity. (2) Micrometer integration that exposes all Kafka client metrics (producer and consumer) via the `/actuator/prometheus` endpoint. (3) Spring Kafka listener metrics including processing time and throughput. These are automatically registered when you include `spring-boot-starter-actuator` and `micrometer-registry-prometheus` dependencies.

### Q2: How would you create a custom health check that reports DOWN when consumer lag is too high?

**Answer**: Implement `HealthIndicator` interface. In the `health()` method: (1) Use `AdminClient.listConsumerGroupOffsets()` to get committed offsets. (2) Use `KafkaConsumer.endOffsets()` to get latest offsets. (3) Calculate lag per partition. (4) Compare total lag against a configurable threshold. (5) Return `Health.up()` or `Health.down()` with lag details. This makes consumer lag visible in Kubernetes readiness probes, causing unhealthy instances to stop receiving traffic.

---

*Next: [05-micrometer-integration.md](./05-micrometer-integration.md) - Micrometer Integration*

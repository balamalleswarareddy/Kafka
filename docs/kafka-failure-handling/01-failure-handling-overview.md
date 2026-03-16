# Kafka Failure Handling Overview

## Table of Contents
1. [Introduction](#introduction)
2. [Types of Failures in Kafka Systems](#types-of-failures)
3. [Failure Categories](#failure-categories)
4. [Producer Failures](#producer-failures)
5. [Consumer Failures](#consumer-failures)
6. [Broker Failures](#broker-failures)
7. [Network Failures](#network-failures)
8. [Application-Level Failures](#application-level-failures)
9. [Failure Handling Strategy Matrix](#failure-handling-strategy-matrix)
10. [Resilience Architecture](#resilience-architecture)
11. [Spring Boot Resilience Configuration](#spring-boot-resilience-configuration)
12. [Common Mistakes](#common-mistakes)
13. [Interview Questions](#interview-questions)

---

## Introduction

Failure handling is the most critical aspect of building production Kafka applications. In distributed systems, failures are not exceptional — they are expected. Your application must be designed to handle every type of failure gracefully.

---

## Types of Failures in Kafka Systems

```
Failure Taxonomy:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Infrastructure Failures:                                 │
│  ├── Broker crash / restart                               │
│  ├── Network partition                                    │
│  ├── Disk failure                                         │
│  ├── ZooKeeper / KRaft outage                             │
│  └── DNS resolution failure                               │
│                                                           │
│  Producer Failures:                                       │
│  ├── Serialization error                                  │
│  ├── Message too large                                    │
│  ├── Buffer full (backpressure)                           │
│  ├── Authorization failure                                │
│  └── Network timeout                                      │
│                                                           │
│  Consumer Failures:                                       │
│  ├── Deserialization error (poison pill)                   │
│  ├── Processing exception                                 │
│  ├── Slow processing (poll timeout)                       │
│  ├── Rebalance during processing                          │
│  └── Offset out of range                                  │
│                                                           │
│  Application Failures:                                    │
│  ├── Database unavailable                                 │
│  ├── External API timeout                                 │
│  ├── Business logic exception                             │
│  ├── Out of memory                                        │
│  └── Thread deadlock                                      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Failure Categories

```
┌──────────────────┬──────────────────┬────────────────────┐
│ Category         │ Retriable?       │ Strategy            │
│─────────────────│─────────────────│───────────────────│
│ Transient        │ YES              │ Retry with backoff  │
│ (network blip,   │                  │                     │
│  leader election) │                  │                     │
│                   │                  │                     │
│ Recoverable      │ YES (with delay) │ Retry with longer   │
│ (broker restart,  │                  │ backoff + DLQ       │
│  dependency down) │                  │                     │
│                   │                  │                     │
│ Non-Recoverable  │ NO               │ Dead letter +       │
│ (bad data,        │                  │ alert               │
│  schema mismatch) │                  │                     │
│                   │                  │                     │
│ Systemic         │ NO (config fix)  │ Alert + manual      │
│ (auth failure,    │                  │ intervention        │
│  topic deleted)   │                  │                     │
└──────────────────┴──────────────────┴────────────────────┘
```

---

## Producer Failures

```
Producer Failure Flow:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  send(message)                                            │
│      │                                                    │
│      ▼                                                    │
│  Serialization ──── Error? ──► Non-retriable             │
│      │                         Log + DLQ                  │
│      ▼                                                    │
│  Partition ──────── Error? ──► Retry metadata refresh     │
│      │                                                    │
│      ▼                                                    │
│  Buffer ─────────── Full? ───► Block (max.block.ms)      │
│      │                         then TimeoutException      │
│      ▼                                                    │
│  Network Send ───── Error? ──► Auto-retry                │
│      │                         (delivery.timeout.ms)      │
│      ▼                                                    │
│  Broker Process ─── Error? ──► Depends on error type     │
│      │                         Retriable: auto-retry      │
│      │                         Non-retriable: callback    │
│      ▼                                                    │
│  Success callback                                         │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Consumer Failures

```
Consumer Failure Decision Tree:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  poll() returns records                                   │
│      │                                                    │
│      ▼                                                    │
│  Deserialize ─── Error? ──► Poison Pill Handler          │
│      │                       Skip + DLQ                   │
│      ▼                                                    │
│  Process ─────── Error? ──► Is it retriable?             │
│      │                       │                            │
│      │                       ├── YES: Retry (N times)     │
│      │                       │   └── Still fails: DLQ     │
│      │                       │                            │
│      │                       └── NO: DLQ immediately      │
│      ▼                                                    │
│  Commit offset                                            │
│      │                                                    │
│      ▼                                                    │
│  Success                                                  │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Resilience Architecture

```
Complete Resilience Architecture:

┌─────────────┐     ┌─────────────┐     ┌──────────────┐
│  Producer    │────►│   Kafka     │────►│  Consumer    │
│             │     │   Cluster   │     │              │
│ Idempotent  │     │ Replicated  │     │ Manual Commit│
│ Retries     │     │ min.ISR=2   │     │ Error Handler│
│ acks=all    │     │             │     │ DLQ Recovery │
│ DLQ fallback│     │             │     │ Circuit Break│
└──────┬──────┘     └─────────────┘     └──────┬───────┘
       │                                        │
       ▼                                        ▼
┌──────────────┐                        ┌──────────────┐
│ Producer DLQ │                        │ Consumer DLQ │
│              │                        │              │
│ Failed sends │                        │ Failed procs │
│ Manual review│                        │ Retry topics │
└──────────────┘                        └──────────────┘
```

---

## Spring Boot Resilience Configuration

```java
@Configuration
public class ResilientKafkaConfig {

    // Producer with full resilience
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        return new DefaultKafkaProducerFactory<>(config);
    }

    // Consumer with error handling and DLQ
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            resilientFactory(ConsumerFactory<String, Object> cf,
                           KafkaTemplate<String, Object> template) {
        
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(6);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        
        // DLQ + exponential backoff
        DeadLetterPublishingRecoverer recoverer = 
            new DeadLetterPublishingRecoverer(template);
        
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
            recoverer, new ExponentialBackOff(1000L, 2.0));
        errorHandler.addNotRetryableExceptions(
            SerializationException.class,
            DeserializationException.class);
        
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
```

---

## Failure Handling Strategy Matrix

```
┌───────────────────────┬────────────┬────────────┬──────────┐
│ Failure Type          │ Detection  │ Recovery   │ Impact   │
│──────────────────────│───────────│───────────│─────────│
│ Broker leader change  │ Automatic  │ Auto-retry │ ~seconds │
│ Network timeout       │ Automatic  │ Auto-retry │ ~seconds │
│ Serialization error   │ Immediate  │ Skip + DLQ │ 1 message│
│ Processing exception  │ Immediate  │ Retry+DLQ  │ 1 message│
│ Consumer crash        │ Heartbeat  │ Rebalance  │ ~30-60s  │
│ Broker crash          │ Controller │ Failover   │ ~seconds │
│ Poison pill           │ Deserialize│ Skip + DLQ │ 1 message│
│ DB unavailable        │ Exception  │ Retry+CB   │ Minutes  │
│ Full cluster outage   │ Connection │ Wait/Alert │ Hours    │
└───────────────────────┴────────────┴────────────┴──────────┘
```

---

## Common Mistakes

### Mistake 1: No Error Handling at All

```java
// BAD: Exception crashes consumer
@KafkaListener(topics = "orders")
public void process(Order order) {
    orderService.process(order); // Unhandled exception → consumer stops!
}

// GOOD: Proper error handling
@KafkaListener(topics = "orders")
public void process(Order order, Acknowledgment ack) {
    try {
        orderService.process(order);
        ack.acknowledge();
    } catch (RetryableException e) {
        throw e; // Let error handler retry
    } catch (Exception e) {
        log.error("Non-retriable error processing order", e);
        ack.acknowledge(); // Skip bad message
        sendToDLQ(order, e);
    }
}
```

---

## Interview Questions

### Q1: How would you design a failure-resilient Kafka application?

**Answer:**
Layer defense in depth: (1) **Producer**: `acks=all`, idempotent, infinite retries with `delivery.timeout.ms`, callback error handling, producer DLQ fallback; (2) **Broker**: `replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`; (3) **Consumer**: Manual offset commit (at-least-once), `DefaultErrorHandler` with exponential backoff, `DeadLetterPublishingRecoverer` for failed messages, non-retriable exception filtering, circuit breaker for external dependencies. Monitor everything: under-replicated partitions, consumer lag, error rates, DLQ depth.

### Q2: What is the difference between retry at the producer level and consumer level?

**Answer:**
Producer retries handle transport-level failures (network timeouts, leader changes, broker unavailability) — the message never reached the broker successfully. Consumer retries handle processing-level failures (database down, business logic errors, external API timeouts) — the message was received but couldn't be processed. Both are needed for a resilient system. Producer retries are automatic; consumer retries are configured via error handlers with DLQ fallback.

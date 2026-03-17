# GCP Managed Kafka and Alternatives

## Table of Contents
1. [Introduction](#introduction)
2. [GCP Kafka Options](#gcp-options)
3. [Managed Service for Apache Kafka](#managed-kafka)
4. [Google Cloud Pub/Sub Comparison](#pubsub-comparison)
5. [Spring Boot Integration](#spring-boot-integration)
6. [When to Use What on GCP](#decision-guide)
7. [Common Mistakes](#common-mistakes)
8. [Best Practices](#best-practices)
9. [Interview Questions](#interview-questions)

---

## Introduction

Google Cloud offers multiple messaging options for Kafka workloads: Managed Service for Apache Kafka (fully managed Kafka), Confluent Cloud on GCP, and Google Cloud Pub/Sub as a Kafka alternative. This chapter covers the options and guides your decision.

---

## GCP Kafka Options

```
GCP Messaging Landscape:

┌──────────────────────────────────────────────────────────────┐
│                                                              │
│  Option 1: Managed Service for Apache Kafka                  │
│  ├── Fully managed Apache Kafka by Google                    │
│  ├── Native Kafka APIs                                       │
│  ├── GCP VPC integration                                     │
│  └── Best for: Teams that need real Kafka on GCP             │
│                                                              │
│  Option 2: Confluent Cloud on GCP                            │
│  ├── Confluent-managed Kafka running on GCP                  │
│  ├── Full Confluent ecosystem                                │
│  ├── Schema Registry, Connect, ksqlDB included               │
│  └── Best for: Complete Kafka ecosystem on GCP               │
│                                                              │
│  Option 3: Google Cloud Pub/Sub                              │
│  ├── Google's native messaging service                       │
│  ├── NOT Kafka — different API, different semantics          │
│  ├── Serverless, auto-scaling, global                        │
│  └── Best for: GCP-native apps, simpler requirements        │
│                                                              │
│  Option 4: Self-managed Kafka on GKE                         │
│  ├── Run Kafka yourself on Kubernetes                        │
│  ├── Full control, more operational burden                   │
│  └── Best for: Custom requirements, existing K8s expertise   │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## Google Cloud Pub/Sub Comparison

```
Kafka vs Pub/Sub:

┌──────────────────────┬──────────────────┬──────────────────┐
│ Feature              │ Apache Kafka     │ Cloud Pub/Sub    │
├──────────────────────┼──────────────────┼──────────────────┤
│ Ordering             │ Per-partition    │ Per-key (ordered │
│                      │                  │ delivery)        │
│ Retention            │ Configurable     │ 31 days max      │
│ Replay               │ By offset        │ By timestamp     │
│ Consumer groups      │ Built-in         │ Subscriptions    │
│ Exactly-once         │ Yes              │ Yes (with dedup) │
│ Message size         │ Configurable     │ 10 MB            │
│ Throughput           │ Very high        │ High             │
│ Global               │ Via replication  │ Native           │
│ Pricing              │ Infrastructure   │ Per message      │
│ Serverless           │ MSK Serverless   │ Always           │
│ Kafka compatibility  │ Native           │ No               │
│ Stream processing    │ Kafka Streams    │ Dataflow         │
│ Schema management    │ Schema Registry  │ Pub/Sub Schemas  │
└──────────────────────┴──────────────────┴──────────────────┘

Choose Kafka on GCP when:
  - Need Kafka API compatibility
  - Complex stream processing (Kafka Streams)
  - Need log compaction
  - Migrating existing Kafka workloads
  - Need very high throughput with low latency

Choose Pub/Sub when:
  - GCP-native development
  - Simpler messaging requirements
  - Need global message delivery
  - Want fully serverless (zero infrastructure)
  - Don't need Kafka-specific features
```

---

## Spring Boot Integration

### GCP Managed Kafka

```yaml
# Similar to standard Kafka configuration
spring:
  kafka:
    bootstrap-servers: ${GCP_KAFKA_BOOTSTRAP_SERVERS}
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: PLAIN
      sasl.jaas.config: >
        org.apache.kafka.common.security.plain.PlainLoginModule required
        username="${GCP_KAFKA_USERNAME}"
        password="${GCP_KAFKA_PASSWORD}";
```

### Pub/Sub (Alternative)

```xml
<!-- Spring Cloud GCP Pub/Sub -->
<dependency>
    <groupId>com.google.cloud</groupId>
    <artifactId>spring-cloud-gcp-starter-pubsub</artifactId>
</dependency>
```

```java
// Publisher
@Service
@RequiredArgsConstructor
public class OrderEventPublisher {
    private final PubSubTemplate pubSubTemplate;

    public void publishOrderCreated(OrderCreatedEvent event) {
        pubSubTemplate.publish("order-events",
            objectMapper.writeValueAsString(event));
    }
}

// Subscriber
@Component
public class OrderEventSubscriber {
    @Bean
    public MessageChannel orderInputChannel() {
        return new DirectChannel();
    }

    @ServiceActivator(inputChannel = "orderInputChannel")
    public void handleOrder(Message<String> message) {
        OrderCreatedEvent event = objectMapper.readValue(
            message.getPayload(), OrderCreatedEvent.class);
        // Process...
    }
}
```

---

## When to Use What on GCP

```
Decision Flowchart:

Need Kafka API compatibility?
├── YES: Need full ecosystem (SR, Connect, ksqlDB)?
│   ├── YES → Confluent Cloud on GCP
│   └── NO → GCP Managed Service for Apache Kafka
│
└── NO: Need global messaging?
    ├── YES → Cloud Pub/Sub
    └── NO: High throughput + low latency?
        ├── YES → GCP Managed Kafka or self-managed on GKE
        └── NO → Cloud Pub/Sub (simpler)
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Using Pub/Sub as Kafka drop-in | API incompatibility | Use managed Kafka if need Kafka API |
| Self-managing Kafka on GKE without expertise | Operational overhead | Use managed service |
| Not considering Pub/Sub for new projects | Over-engineering | Evaluate Pub/Sub for simpler needs |

---

## Best Practices

1. **Evaluate Pub/Sub first** for new GCP projects — simpler and cheaper.
2. **Use managed Kafka** if you need Kafka compatibility.
3. **Use Confluent Cloud on GCP** for the full Kafka ecosystem.
4. **Avoid self-managed** unless you have strong K8s and Kafka expertise.
5. **Use VPC Service Controls** for network security.

---

## Interview Questions

### Q1: When would you choose Google Cloud Pub/Sub over Kafka on GCP?

**Answer**: Choose Pub/Sub when: (1) The team is GCP-native and doesn't have Kafka expertise. (2) The use case is straightforward pub/sub without needing Kafka Streams or log compaction. (3) Global message delivery is required (Pub/Sub is natively global). (4) You want fully serverless with zero infrastructure management. (5) Cost optimization for moderate throughput. Choose Kafka when you need Kafka API compatibility, complex stream processing, log compaction, or are migrating existing Kafka workloads.

---

*Next: [06-cloud-migration-strategies.md](./06-cloud-migration-strategies.md) - Cloud Migration Strategies*

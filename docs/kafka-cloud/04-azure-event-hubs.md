# Azure Event Hubs for Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Kafka Compatibility](#kafka-compatibility)
3. [Architecture](#architecture)
4. [Spring Boot Integration](#spring-boot-integration)
5. [Limitations and Differences](#limitations)
6. [When to Use Event Hubs vs Native Kafka](#when-to-use)
7. [Common Mistakes](#common-mistakes)
8. [Best Practices](#best-practices)
9. [Interview Questions](#interview-questions)

---

## Introduction

Azure Event Hubs provides a Kafka-compatible endpoint, allowing applications that use Kafka client libraries to connect to Event Hubs without code changes. It's an attractive option for teams already invested in the Azure ecosystem.

---

## Kafka Compatibility

```
Azure Event Hubs Kafka Surface:

Event Hubs exposes a Kafka protocol-compatible endpoint:
  Your Kafka app → Kafka protocol → Event Hubs (Azure)

Supported:
  ✓ Producer API (send messages)
  ✓ Consumer API (receive messages)
  ✓ Consumer Groups
  ✓ Kafka protocol versions 1.0+
  ✓ SASL/PLAIN authentication
  ✓ TLS encryption
  ✓ Exactly-once semantics (Premium/Dedicated)

NOT Supported:
  ✗ Kafka AdminClient API (use Azure SDK instead)
  ✗ Kafka Transactions (Standard tier)
  ✗ Log compaction
  ✗ Custom partitioner (hash-based only)
  ✗ Kafka Connect (use Azure alternatives)
  ✗ Kafka Streams (limited support)
  ✗ Schema Registry (use Azure Schema Registry)

Mapping:
  Kafka Topic        → Event Hub (within a namespace)
  Kafka Partition     → Event Hub Partition
  Kafka Consumer Group → Event Hub Consumer Group
  Kafka Offset       → Event Hub Sequence Number
```

---

## Spring Boot Integration

```yaml
spring:
  kafka:
    bootstrap-servers: ${EVENT_HUBS_NAMESPACE}.servicebus.windows.net:9093
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: PLAIN
      sasl.jaas.config: >
        org.apache.kafka.common.security.plain.PlainLoginModule required
        username="$ConnectionString"
        password="${EVENT_HUBS_CONNECTION_STRING}";
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      acks: all
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      auto-offset-reset: earliest
      group-id: ${spring.application.name}
```

---

## Limitations and Differences

```
Key Differences from Apache Kafka:

┌──────────────────────┬──────────────────┬──────────────────┐
│ Feature              │ Apache Kafka     │ Event Hubs       │
├──────────────────────┼──────────────────┼──────────────────┤
│ Partitions (max)     │ Unlimited        │ 32 (Standard)    │
│                      │                  │ 100 (Premium)    │
│ Retention (max)      │ Unlimited        │ 90 days          │
│ Message size (max)   │ Configurable     │ 1 MB (Standard)  │
│ Log compaction       │ Yes              │ No               │
│ Transactions         │ Yes              │ Premium only     │
│ Admin API            │ Full             │ Limited           │
│ Schema Registry      │ Confluent SR     │ Azure SR          │
│ Kafka Connect        │ Yes              │ No (use Azure)   │
│ Kafka Streams        │ Full             │ Limited           │
│ Pricing model        │ Infrastructure   │ Per throughput    │
│                      │                  │ unit (TU/PU)     │
└──────────────────────┴──────────────────┴──────────────────┘
```

---

## When to Use Event Hubs vs Native Kafka

```
Choose Event Hubs when:
  ✓ Already heavily invested in Azure
  ✓ Need tight Azure service integration
  ✓ Simple pub/sub use cases
  ✓ Don't need log compaction or Kafka Streams
  ✓ Want Azure-managed SLA and support

Choose Native Kafka (MSK/Confluent) when:
  ✓ Need full Kafka feature set
  ✓ Use Kafka Streams or Kafka Connect
  ✓ Need log compaction
  ✓ Need > 32 partitions per topic
  ✓ Need Confluent Schema Registry
  ✓ Complex event processing requirements
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Expecting full Kafka compatibility | Missing features | Check compatibility matrix |
| Using Kafka AdminClient | API calls fail | Use Azure SDK for topic management |
| Not handling partition limits | Can't scale consumers | Plan partitions within limits |
| Using Standard tier for transactions | Transactions fail | Use Premium/Dedicated |
| Ignoring throughput unit limits | Throttling | Right-size TU/PU allocation |

---

## Best Practices

1. **Use Premium tier** for production workloads needing transactions.
2. **Plan partition count** carefully — limited and can't be decreased.
3. **Use Azure SDK** for administrative operations (topic management).
4. **Test Kafka compatibility** before committing — verify your features work.
5. **Use Private Endpoints** for VNet integration.
6. **Monitor with Azure Monitor** — native integration.
7. **Consider native Kafka** if you need Kafka Streams or Connect.

---

## Interview Questions

### Q1: Can you simply point a Spring Boot Kafka application at Azure Event Hubs?

**Answer**: For basic producer/consumer operations, yes — change the bootstrap servers to the Event Hubs endpoint and configure SASL/PLAIN authentication with the connection string. However, there are important limitations: no Kafka AdminClient support (use Azure SDK for topic management), no log compaction, limited partition counts, and Kafka Streams/Connect are not fully supported. Test thoroughly before migrating.

### Q2: When would you recommend Azure Event Hubs over AWS MSK for a Kafka workload?

**Answer**: Recommend Event Hubs when: the team is Azure-native and wants tight integration with Azure services (Functions, Logic Apps, Stream Analytics). The use case is straightforward pub/sub without needing Kafka Streams, Connect, or log compaction. When the team values simplicity over Kafka feature completeness. Choose MSK or Confluent when full Kafka compatibility is required.

---

*Next: [05-gcp-managed-kafka.md](./05-gcp-managed-kafka.md) - GCP Managed Kafka*

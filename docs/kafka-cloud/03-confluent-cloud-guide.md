# Confluent Cloud Guide

## Table of Contents
1. [Introduction](#introduction)
2. [Confluent Cloud Architecture](#architecture)
3. [Cluster Types](#cluster-types)
4. [Setup and Configuration](#setup)
5. [Spring Boot Integration](#spring-boot-integration)
6. [Schema Registry](#schema-registry)
7. [Kafka Connect](#kafka-connect)
8. [ksqlDB](#ksqldb)
9. [Monitoring and Metrics](#monitoring)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Confluent Cloud is a fully managed Kafka service built by the creators of Apache Kafka. It offers the most complete Kafka ecosystem: managed Schema Registry, Kafka Connect, ksqlDB, and advanced features like cluster linking and stream governance.

---

## Confluent Cloud Architecture

```
Confluent Cloud Ecosystem:

┌─────────────────────────────────────────────────────────────┐
│                    Confluent Cloud                          │
│                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Kafka Cluster│  │   Schema     │  │   Kafka      │     │
│  │ (Managed     │  │   Registry   │  │   Connect    │     │
│  │  Brokers)    │  │ (Managed)    │  │ (Managed)    │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │   ksqlDB     │  │   Stream     │  │   Cluster    │     │
│  │ (Managed)    │  │  Governance  │  │   Linking    │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│                                                             │
│  Available on: AWS, GCP, Azure (multi-cloud)               │
│                                                             │
└─────────────────────────────────────────────────────────────┘

Unique Features:
  - Stream Governance: Data catalog, lineage, quality
  - Cluster Linking: Replicate between clusters (no MirrorMaker)
  - Fully managed connectors: 200+ pre-built connectors
  - ksqlDB: SQL-like stream processing
  - Multi-cloud: Same API across AWS, GCP, Azure
```

---

## Cluster Types

```
┌────────────────┬────────────────┬────────────────┬────────────────┐
│ Feature        │ Basic          │ Standard       │ Dedicated      │
├────────────────┼────────────────┼────────────────┼────────────────┤
│ SLA            │ 99.5%          │ 99.95%         │ 99.99%         │
│ Multi-AZ       │ No             │ Yes            │ Yes            │
│ Throughput     │ 100 MB/s       │ 100 MB/s       │ Customizable   │
│ Network        │ Internet/VPC   │ Internet/VPC   │ Private Link   │
│ Encryption     │ At rest + TLS  │ At rest + TLS  │ BYOK + TLS    │
│ Partitions     │ Limited        │ Higher limit   │ Unlimited      │
│ Best for       │ Dev/staging    │ Production     │ Enterprise     │
└────────────────┴────────────────┴────────────────┴────────────────┘
```

---

## Spring Boot Integration

### Configuration

```yaml
spring:
  kafka:
    bootstrap-servers: ${CONFLUENT_BOOTSTRAP_SERVERS}
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: PLAIN
      sasl.jaas.config: >
        org.apache.kafka.common.security.plain.PlainLoginModule required
        username="${CONFLUENT_API_KEY}"
        password="${CONFLUENT_API_SECRET}";
      # Schema Registry
      schema.registry.url: ${CONFLUENT_SR_URL}
      basic.auth.credentials.source: USER_INFO
      basic.auth.user.info: ${CONFLUENT_SR_KEY}:${CONFLUENT_SR_SECRET}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      acks: all
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer
      auto-offset-reset: earliest
      properties:
        specific.avro.reader: true
```

### Connection Test

```java
@Component
@Slf4j
public class ConfluentCloudHealthCheck implements CommandLineRunner {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Override
    public void run(String... args) {
        try {
            kafkaTemplate.send("health-check", "startup",
                "Service started at " + Instant.now()).get(10, TimeUnit.SECONDS);
            log.info("Successfully connected to Confluent Cloud");
        } catch (Exception e) {
            log.error("Failed to connect to Confluent Cloud", e);
        }
    }
}
```

---

## Schema Registry

```
Confluent Cloud Schema Registry:
  - Fully managed, no separate deployment needed
  - Supports Avro, Protobuf, and JSON Schema
  - Schema evolution with compatibility modes
  - Stream Governance integration (data catalog)

Configuration:
  URL:  https://psrc-xxxxx.us-east-2.aws.confluent.cloud
  Auth: API Key + Secret (separate from Kafka cluster keys)

Features:
  - Schema validation on produce (server-side)
  - Centralized schema management UI
  - Schema diff and compatibility testing
  - Export/import schemas
```

---

## Monitoring and Metrics

```
Confluent Cloud Monitoring:

Built-in Metrics API:
  /kafka/v3/clusters/{cluster_id}/topics
  /kafka/v3/clusters/{cluster_id}/consumer-groups

Metrics available:
  - Cluster throughput (bytes/sec in and out)
  - Consumer lag per consumer group
  - Active connections
  - Request latency
  - Partition count per topic
  - Storage used

Integration with:
  - Datadog (native integration)
  - Prometheus (via Metrics API)
  - Grafana Cloud
  - Custom dashboards via REST API

Confluent Cloud CLI:
  confluent kafka cluster list
  confluent kafka topic list
  confluent kafka consumer group lag describe --group my-group
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Using Basic cluster for production | Low availability, no multi-AZ | Use Standard or Dedicated |
| Not managing API keys | Security risk | Rotate keys, use service accounts |
| Ignoring egress costs | Surprising bills | Use PrivateLink, reduce cross-region |
| Not using Schema Registry | No schema governance | Always use SR with Confluent Cloud |
| Using internet access in production | Latency, security | Use VPC peering or PrivateLink |

---

## Best Practices

1. **Use Standard or Dedicated** for production.
2. **Use API keys per service** — not shared keys.
3. **Enable Schema Registry** — it's included, use it.
4. **Use VPC peering or PrivateLink** — avoid public internet.
5. **Monitor via Metrics API** — integrate with your observability stack.
6. **Use Terraform Confluent Provider** — infrastructure as code.
7. **Enable audit logging** — track who did what.
8. **Use cluster linking** for multi-region instead of MirrorMaker.

---

## Interview Questions

### Q1: What makes Confluent Cloud different from AWS MSK?

**Answer**: Confluent Cloud is built by the Kafka creators and offers the most complete managed ecosystem: built-in Schema Registry, managed Kafka Connect with 200+ connectors, ksqlDB for stream processing, Stream Governance for data cataloging, and Cluster Linking for multi-cluster replication. MSK offers vanilla Apache Kafka with AWS integration. Confluent is multi-cloud (AWS, GCP, Azure); MSK is AWS-only. Confluent typically costs more but provides more out-of-the-box functionality.

### Q2: How do you manage access control in Confluent Cloud?

**Answer**: Confluent Cloud uses API key-based authentication with RBAC (Role-Based Access Control). Create service accounts per application, generate API keys for each, and assign roles: DeveloperRead (consume), DeveloperWrite (produce), ResourceOwner (full access per resource), or CloudClusterAdmin. Combine with ACLs for fine-grained topic/group-level access. For enterprise: integrate with SSO providers for the Confluent Cloud UI.

---

*Next: [04-azure-event-hubs.md](./04-azure-event-hubs.md) - Azure Event Hubs*

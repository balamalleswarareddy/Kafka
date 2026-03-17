# Confluent Schema Registry

## Table of Contents
1. [Introduction](#introduction)
2. [What is Schema Registry?](#what-is-schema-registry)
3. [Architecture](#architecture)
4. [Schema Registration Flow](#schema-registration-flow)
5. [REST API](#rest-api)
6. [Compatibility Modes](#compatibility-modes)
7. [Subject Naming Strategies](#subject-naming-strategies)
8. [Schema Registry with Spring Boot](#spring-boot-integration)
9. [High Availability](#high-availability)
10. [Security](#security)
11. [Monitoring](#monitoring)
12. [Common Mistakes](#common-mistakes)
13. [Best Practices](#best-practices)
14. [Interview Questions](#interview-questions)

---

## Introduction

Confluent Schema Registry is a centralized repository for managing and validating schemas used by Kafka producers and consumers. It enforces data contracts, prevents incompatible schema changes, and ensures that producers and consumers can evolve independently without breaking each other.

---

## What is Schema Registry?

```
Without Schema Registry:
┌──────────┐                          ┌──────────┐
│ Producer │──── raw bytes ──────────►│ Consumer │
│ (V2 schema)                         │(V1 schema)│
└──────────┘                          └──────────┘
  Problem: Consumer can't read V2 data!
  No validation, no versioning, no safety net.

With Schema Registry:
┌──────────┐  1.register  ┌─────────────────┐  3.fetch   ┌──────────┐
│ Producer │─────────────►│ Schema Registry │◄───────────│ Consumer │
│          │  2.ID=42     │                 │  4.schema  │          │
│          │◄─────────────│  Validates:     │───────────►│          │
└──────────┘              │  ✓ Compatible?  │            └──────────┘
     │                    │  ✓ Valid format?│
     │ [0x00][42][data]   │  ✓ Registered? │
     └───────────────────►│                 │
            Kafka         └─────────────────┘

Benefits:
  ✓ Central schema management
  ✓ Compatibility enforcement
  ✓ Schema versioning
  ✓ Serializer/deserializer integration
  ✓ REST API for schema operations
  ✓ UI for browsing schemas
```

---

## Architecture

```
Schema Registry Architecture:

┌──────────────────────────────────────────────────────────────┐
│                                                              │
│  Producers              Schema Registry          Consumers   │
│  ┌──────┐               ┌──────────────┐        ┌──────┐   │
│  │Svc A │──register────►│              │◄──fetch─│Svc X │   │
│  └──────┘               │   REST API   │        └──────┘   │
│  ┌──────┐               │   (port 8081)│        ┌──────┐   │
│  │Svc B │──register────►│              │◄──fetch─│Svc Y │   │
│  └──────┘               └──────┬───────┘        └──────┘   │
│                                │                            │
│                         ┌──────▼───────┐                    │
│                         │   Kafka      │                    │
│                         │  _schemas    │                    │
│                         │  (internal   │                    │
│                         │   topic)     │                    │
│                         └──────────────┘                    │
│                                                              │
│  Schema Registry stores schemas in a special Kafka topic:    │
│  '_schemas' — compacted, replicated, durable                │
│                                                              │
│  This means Schema Registry itself is backed by Kafka!       │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## Schema Registration Flow

```
Step-by-step flow when Producer sends a message:

1. Producer has OrderCreatedEvent (Avro schema)
2. KafkaAvroSerializer checks local cache for schema ID
3. Cache miss → POST schema to Schema Registry
4. Schema Registry:
   a. Validates schema format (valid Avro?)
   b. Checks compatibility (backward compatible with previous version?)
   c. If compatible: assigns ID, stores in _schemas topic
   d. Returns schema ID (e.g., 42)
5. Serializer caches ID locally
6. Serializes message: [0x00][00 00 00 2A][avro data]
                         magic  schema ID=42  payload
7. Sends to Kafka

Next message with same schema:
1. Serializer finds ID in local cache (42)
2. Serializes: [0x00][00 00 00 2A][avro data]
3. Sends to Kafka (no Schema Registry call!)

Schema Registry calls are CACHED — only first message is slow.
```

---

## REST API

### Common Operations

```bash
# List all subjects
GET /subjects
# Response: ["order.events-value", "payment.events-value"]

# Get all versions of a subject
GET /subjects/order.events-value/versions
# Response: [1, 2, 3]

# Get specific version
GET /subjects/order.events-value/versions/2
# Response: {"subject":"order.events-value","version":2,"id":42,"schema":"..."}

# Get latest version
GET /subjects/order.events-value/versions/latest

# Register a new schema
POST /subjects/order.events-value/versions
Content-Type: application/vnd.schemaregistry.v1+json
{
  "schema": "{\"type\":\"record\",\"name\":\"OrderCreatedEvent\",...}"
}
# Response: {"id": 43}

# Test compatibility before registering
POST /compatibility/subjects/order.events-value/versions/latest
{
  "schema": "{\"type\":\"record\",...}"
}
# Response: {"is_compatible": true}

# Get schema by global ID
GET /schemas/ids/42

# Delete a subject (soft delete)
DELETE /subjects/order.events-value

# Get compatibility level
GET /config/order.events-value
# Response: {"compatibilityLevel": "BACKWARD"}

# Set compatibility level
PUT /config/order.events-value
{"compatibility": "FULL"}
```

---

## Compatibility Modes

```
┌─────────────────┬────────────────────────────────────────────────┐
│ Mode            │ Rules                                          │
├─────────────────┼────────────────────────────────────────────────┤
│ BACKWARD        │ New schema can READ old data                   │
│ (default)       │ ✓ Add fields with defaults                    │
│                 │ ✓ Remove fields                               │
│                 │ ✗ Add required fields without defaults        │
│                 │                                                │
│ Use when: Consumers upgrade BEFORE producers                    │
├─────────────────┼────────────────────────────────────────────────┤
│ FORWARD         │ Old schema can READ new data                   │
│                 │ ✓ Add fields                                  │
│                 │ ✓ Remove fields with defaults                 │
│                 │ ✗ Remove required fields                      │
│                 │                                                │
│ Use when: Producers upgrade BEFORE consumers                    │
├─────────────────┼────────────────────────────────────────────────┤
│ FULL            │ Both backward AND forward compatible            │
│                 │ ✓ Add fields with defaults                    │
│                 │ ✓ Remove fields with defaults                 │
│                 │ ✗ Add/remove required fields                  │
│                 │                                                │
│ Use when: Independent upgrades (RECOMMENDED)                    │
├─────────────────┼────────────────────────────────────────────────┤
│ NONE            │ No compatibility checks                        │
│                 │ ✓ Any change allowed                          │
│                 │ ⚠ Dangerous in production                     │
│                 │                                                │
│ Use when: Development/testing only                              │
├─────────────────┼────────────────────────────────────────────────┤
│ BACKWARD_       │ Backward with ALL previous versions            │
│ TRANSITIVE      │ (not just the last one)                       │
├─────────────────┼────────────────────────────────────────────────┤
│ FORWARD_        │ Forward with ALL previous versions             │
│ TRANSITIVE      │                                                │
├─────────────────┼────────────────────────────────────────────────┤
│ FULL_           │ Full compatibility with ALL previous versions  │
│ TRANSITIVE      │ (SAFEST — recommended for critical topics)    │
└─────────────────┴────────────────────────────────────────────────┘
```

### Compatibility Examples

```
BACKWARD Compatible Changes:
  V1: {name: string, age: int}
  V2: {name: string, age: int, email: string default ""}  ← Add with default ✓
  V3: {name: string, email: string default ""}             ← Remove field ✓

NOT Backward Compatible:
  V1: {name: string, age: int}
  V2: {name: string, age: int, phone: string}             ← No default ✗
      (Old data doesn't have 'phone', new reader can't assign value)

FORWARD Compatible Changes:
  V1: {name: string, age: int, email: string default ""}
  V2: {name: string, age: int}                             ← Remove with default ✓
  V3: {name: string, age: int, phone: string}              ← Add field ✓

FULL Compatible:
  ONLY changes that are BOTH backward and forward:
  ✓ Add optional fields with defaults
  ✓ Remove optional fields with defaults
  ✗ Everything else
```

---

## Subject Naming Strategies

```
Subject = Schema Registry's way of grouping schema versions

Strategy 1: TopicNameStrategy (DEFAULT)
  Topic: order.events
  Key subject:   order.events-key
  Value subject: order.events-value
  Rule: One schema per topic

Strategy 2: RecordNameStrategy
  Topic: order.events (can have multiple event types)
  Subject: com.example.events.OrderCreatedEvent
  Subject: com.example.events.OrderShippedEvent
  Rule: One schema per record type (multiple types per topic)

Strategy 3: TopicRecordNameStrategy
  Subject: order.events-com.example.events.OrderCreatedEvent
  Rule: Combination of topic and record type

┌─────────────────────────┬────────────────────────────────────┐
│ Strategy                │ When to Use                        │
├─────────────────────────┼────────────────────────────────────┤
│ TopicNameStrategy       │ One event type per topic (simple)  │
│ RecordNameStrategy      │ Multiple event types per topic     │
│ TopicRecordNameStrategy │ Same event type across topics      │
└─────────────────────────┴────────────────────────────────────┘
```

---

## Spring Boot Integration

```yaml
# application.yml
spring:
  kafka:
    properties:
      schema.registry.url: ${SCHEMA_REGISTRY_URL:http://localhost:8081}
      # Authentication (if using Confluent Cloud)
      basic.auth.credentials.source: USER_INFO
      basic.auth.user.info: ${SR_API_KEY}:${SR_API_SECRET}
      # Schema auto-registration
      auto.register.schemas: ${AUTO_REGISTER_SCHEMAS:false}
      # Use latest schema version
      use.latest.version: true
      # Subject naming strategy
      value.subject.name.strategy: io.confluent.kafka.serializers.subject.TopicNameStrategy
```

### Programmatic Schema Registration

```java
@Component
@RequiredArgsConstructor
public class SchemaManager {

    private final SchemaRegistryClient schemaRegistryClient;

    @PostConstruct
    public void registerSchemas() throws Exception {
        // Register schema if not exists
        String schemaString = loadSchema("avro/order-created.avsc");
        Schema avroSchema = new Schema.Parser().parse(schemaString);

        // Check compatibility first
        boolean compatible = schemaRegistryClient.testCompatibility(
            "order.events-value", avroSchema);

        if (compatible) {
            int id = schemaRegistryClient.register(
                "order.events-value", avroSchema);
            log.info("Registered schema with ID: {}", id);
        } else {
            log.error("Schema is NOT compatible! Aborting registration.");
            throw new SchemaIncompatibleException(
                "New schema breaks compatibility");
        }
    }
}
```

---

## High Availability

```
Schema Registry HA Deployment:

┌──────────────────────────────────────────────────────────┐
│                                                          │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐     │
│  │ SR Node 1   │  │ SR Node 2   │  │ SR Node 3   │     │
│  │ (LEADER)    │  │ (FOLLOWER)  │  │ (FOLLOWER)  │     │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘     │
│         │                │                │             │
│         └────────────────┼────────────────┘             │
│                          │                              │
│                   ┌──────▼──────┐                       │
│                   │   Kafka     │                       │
│                   │  _schemas   │                       │
│                   │   topic     │                       │
│                   └─────────────┘                       │
│                                                          │
│  - Only leader handles writes (registrations)           │
│  - All nodes handle reads (schema lookups)              │
│  - If leader fails, a follower becomes leader           │
│  - Put behind a load balancer for reads                 │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Auto-register in production | Unreviewed schema changes | Disable auto-register; use CI/CD |
| NONE compatibility mode in prod | Any breaking change allowed | Use FULL or FULL_TRANSITIVE |
| Not caching schema lookups | Every message hits Schema Registry | Clients cache by default; verify config |
| Single Schema Registry instance | Single point of failure | Deploy 3+ nodes behind LB |
| Not backing up _schemas topic | Lose all schemas | Ensure proper replication and backup |
| Ignoring compatibility test results | Breaking changes deployed | Run compatibility tests in CI |

---

## Best Practices

1. **Use FULL_TRANSITIVE compatibility** for critical topics.
2. **Disable auto-registration in production** — register via CI/CD pipeline.
3. **Test compatibility in CI** — fail the build if schema is incompatible.
4. **Deploy Schema Registry in HA mode** — minimum 3 nodes.
5. **Version control all schemas** — `.avsc` files in git alongside code.
6. **Monitor Schema Registry** — schema count, registration failures, latency.
7. **Use a schema review process** — treat schemas like API contracts.
8. **Set up Schema Registry UI** — Confluent Control Center or open-source alternatives.

---

## Interview Questions

### Q1: What happens if Schema Registry is down?

**Answer**: Producers and consumers cache schemas locally. If the cache has the schema ID, operations continue normally. Only the first message with a new/unknown schema requires a Schema Registry call. If that call fails, the producer/consumer will throw an exception. In practice, Schema Registry downtime is rare (it's backed by Kafka itself) and short outages are transparent due to caching.

### Q2: How would you integrate Schema Registry into a CI/CD pipeline?

**Answer**: 
1. Store `.avsc` schema files in the service's git repository.
2. In the CI pipeline, run a compatibility test against Schema Registry using `POST /compatibility/subjects/{subject}/versions/latest`.
3. If compatible, register the new schema during deployment.
4. If incompatible, fail the build and alert the developer.
5. Disable `auto.register.schemas` in production so only the CI/CD pipeline can register schemas.

### Q3: Explain the difference between BACKWARD and FULL compatibility.

**Answer**: 
- **BACKWARD**: New schema can read old data. You can add fields with defaults and remove fields. Consumers upgrade first.
- **FULL**: Both backward AND forward compatible. You can only add or remove fields that have defaults. Both producers and consumers can upgrade independently. FULL is safer because it doesn't matter which side upgrades first.

---

*Next: [04-schema-evolution-strategies.md](./04-schema-evolution-strategies.md) - Schema Evolution Strategies*

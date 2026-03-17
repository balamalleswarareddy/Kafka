# Kafka Serialization Overview

## Table of Contents
1. [Introduction](#introduction)
2. [Why Serialization Matters](#why-serialization-matters)
3. [Serialization Formats Compared](#serialization-formats-compared)
4. [JSON Serialization](#json-serialization)
5. [Apache Avro](#apache-avro)
6. [Protocol Buffers (Protobuf)](#protocol-buffers)
7. [String and Byte Array](#string-and-byte-array)
8. [Custom Serializers](#custom-serializers)
9. [Spring Boot Configuration](#spring-boot-configuration)
10. [Performance Benchmarks](#performance-benchmarks)
11. [Common Mistakes](#common-mistakes)
12. [Best Practices](#best-practices)
13. [Interview Questions](#interview-questions)

---

## Introduction

Kafka stores messages as byte arrays. Producers must serialize objects into bytes before sending, and consumers must deserialize bytes back into objects. The choice of serialization format affects performance, schema evolution, interoperability, and developer experience. This chapter compares the most common formats and guides you toward the right choice for your use case.

---

## Why Serialization Matters

```
The Serialization Pipeline:

Producer:
  Java Object ──► Serializer ──► byte[] ──► Kafka Broker

Consumer:
  Kafka Broker ──► byte[] ──► Deserializer ──► Java Object

Why the choice matters:
┌──────────────────────────────────────────────────────────┐
│ Factor            │ Impact                               │
├───────────────────┼──────────────────────────────────────┤
│ Message size      │ Storage cost, network bandwidth      │
│ Ser/deser speed   │ Producer/consumer throughput          │
│ Schema evolution  │ Can you change fields without breaking│
│ Interoperability  │ Can other languages read your data?  │
│ Human readability │ Debugging, logging ease              │
│ Type safety       │ Compile-time error detection         │
│ Schema enforcement│ Prevent bad data from entering Kafka │
└───────────────────┴──────────────────────────────────────┘
```

---

## Serialization Formats Compared

```
┌──────────────┬────────┬─────────┬──────────┬──────────┬──────────────┐
│ Feature      │ JSON   │ Avro    │ Protobuf │ String   │ MessagePack  │
├──────────────┼────────┼─────────┼──────────┼──────────┼──────────────┤
│ Format       │ Text   │ Binary  │ Binary   │ Text     │ Binary       │
│ Schema       │ None*  │ Required│ Required │ None     │ None         │
│ Size         │ Large  │ Small   │ Small    │ Varies   │ Medium       │
│ Speed        │ Medium │ Fast    │ Fast     │ Fast     │ Fast         │
│ Readability  │ High   │ None    │ None     │ High     │ None         │
│ Evolution    │ Manual │ Built-in│ Built-in │ N/A      │ Manual       │
│ Type safety  │ No     │ Yes     │ Yes      │ No       │ No           │
│ Ecosystem    │ Every- │ Kafka-  │ gRPC,    │ Every-   │ Redis,       │
│              │ where  │ native  │ Google   │ where    │ MessagePack  │
│ Registry     │ JSON*  │ Yes     │ Yes      │ N/A      │ N/A          │
│ Compression  │ Needed │ Built-in│ Built-in │ Needed   │ Moderate     │
└──────────────┴────────┴─────────┴──────────┴──────────┴──────────────┘

* JSON Schema exists but is less commonly used with Kafka
```

---

## JSON Serialization

### When to Use JSON

```
Good for:
  ✓ Rapid development and prototyping
  ✓ Debugging (human-readable in Kafka tools)
  ✓ Small teams with simple schemas
  ✓ Integration with HTTP/REST ecosystems
  ✓ When schema evolution isn't a concern yet

Bad for:
  ✗ High-throughput systems (large message size)
  ✗ Systems requiring strict schema enforcement
  ✗ Cross-team contracts (no type safety)
  ✗ Long-term data storage (no evolution guarantees)
```

### Spring Boot JSON Configuration

```java
// Producer configuration
@Configuration
public class KafkaProducerConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            JsonSerializer.class);
        // Include type info in headers for polymorphic deserialization
        config.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);
        return new DefaultKafkaProducerFactory<>(config);
    }
}

// Consumer configuration
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.*");
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

---

## Apache Avro

```
Avro is the most popular serialization format for Kafka:

Schema (order.avsc):
{
  "type": "record",
  "name": "OrderCreated",
  "namespace": "com.example.events",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "currency", "type": "string", "default": "USD"},
    {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
  ]
}

Serialized binary (example):
  JSON:  {"orderId":"123","customerId":"456","amount":99.99} = 55 bytes
  Avro:  [binary: schema ID + encoded fields]                = 23 bytes
         (Schema is stored in Schema Registry, not in message)

Why Avro + Kafka:
  1. Schema Registry manages schemas centrally
  2. Producers/consumers resolve schemas automatically
  3. Schema evolution is enforced (backward/forward compatibility)
  4. Small message size (no field names in payload)
  5. Code generation provides type safety
```

See: [02-avro-deep-dive.md](./02-avro-deep-dive.md) for complete Avro coverage.

---

## Protocol Buffers (Protobuf)

```
Protobuf (Google's format), increasingly used with Kafka:

Schema (order.proto):
syntax = "proto3";
package com.example.events;

message OrderCreated {
  string order_id = 1;
  string customer_id = 2;
  double amount = 3;
  string currency = 4;
  int64 timestamp = 5;
}

Key differences from Avro:
┌──────────────┬─────────────────┬─────────────────┐
│ Feature      │ Avro            │ Protobuf        │
├──────────────┼─────────────────┼─────────────────┤
│ Schema lang  │ JSON            │ .proto files    │
│ Field IDs    │ By name         │ By number       │
│ Null support │ Union types     │ Optional/wrapper│
│ Evolution    │ Name-based      │ Number-based    │
│ Code gen     │ Optional        │ Required        │
│ gRPC support │ No              │ Native          │
│ Kafka support│ Native          │ Via SR plugin   │
│ Compression  │ Slightly better │ Slightly faster │
└──────────────┴─────────────────┴─────────────────┘

Choose Protobuf when:
  - Already using gRPC
  - Google Cloud ecosystem
  - Team prefers .proto file workflow
  - Need strong cross-language support
```

### Protobuf with Spring Boot

```java
// pom.xml: Add protobuf serializer
// <dependency>
//   <groupId>io.confluent</groupId>
//   <artifactId>kafka-protobuf-serializer</artifactId>
// </dependency>

@Configuration
public class KafkaProtobufConfig {

    @Bean
    public ProducerFactory<String, Message> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            KafkaProtobufSerializer.class);
        config.put("schema.registry.url", schemaRegistryUrl);
        return new DefaultKafkaProducerFactory<>(config);
    }
}
```

---

## Custom Serializers

```java
// When you need full control over serialization
public class OrderSerializer implements Serializer<Order> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, Order data) {
        if (data == null) return null;
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (JsonProcessingException e) {
            throw new SerializationException(
                "Error serializing Order", e);
        }
    }
}

public class OrderDeserializer implements Deserializer<Order> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Order deserialize(String topic, byte[] data) {
        if (data == null) return null;
        try {
            return objectMapper.readValue(data, Order.class);
        } catch (IOException e) {
            throw new SerializationException(
                "Error deserializing Order", e);
        }
    }
}
```

---

## Performance Benchmarks

```
Benchmark: 1 million messages, 10-field event object

┌──────────────┬──────────────┬──────────────┬──────────────┐
│ Format       │ Avg Size     │ Serialize    │ Deserialize  │
│              │ (bytes)      │ (msg/sec)    │ (msg/sec)    │
├──────────────┼──────────────┼──────────────┼──────────────┤
│ JSON         │ 250          │ 450,000      │ 380,000      │
│ Avro         │ 85           │ 1,200,000    │ 1,100,000    │
│ Protobuf     │ 78           │ 1,400,000    │ 1,300,000    │
│ MessagePack  │ 120          │ 800,000      │ 750,000      │
│ String/CSV   │ 200          │ 1,500,000    │ 1,400,000    │
└──────────────┴──────────────┴──────────────┴──────────────┘

Takeaway:
  - Avro and Protobuf are 3x smaller and 3x faster than JSON
  - At scale, this means 3x less storage and 3x more throughput
  - For 1 billion messages/day: JSON = 250GB, Avro = 85GB
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Using JSON for high-throughput topics | 3x more storage and bandwidth | Use Avro or Protobuf |
| Not using Schema Registry | No schema enforcement or evolution | Set up Schema Registry from day one |
| Embedding schema in every message | Huge overhead per message | Use Schema Registry (schema ID only) |
| Ignoring serialization errors | Consumer crashes on bad data | Add error handling in deserializers |
| Mixing formats on same topic | Deserialization failures | One format per topic, enforced |
| Not versioning schemas | Breaking changes break consumers | Use compatibility modes |

---

## Best Practices

1. **Choose your format early** — switching later requires topic migration.
2. **Use Avro for most Kafka use cases** — best Kafka ecosystem support.
3. **Use Protobuf if already in gRPC ecosystem** — avoid mixing formats.
4. **Use JSON only for development/prototyping** — not for production at scale.
5. **Always use Schema Registry** — even with JSON (JSON Schema support exists).
6. **Handle deserialization errors gracefully** — use `ErrorHandlingDeserializer`.
7. **Benchmark your specific payloads** — generic benchmarks may not match your data.

---

## Interview Questions

### Q1: Why is Avro preferred over JSON for Kafka?

**Answer**: Three main reasons: (1) **Size**: Avro stores data without field names (schema is in the registry), making messages 3x smaller. (2) **Schema evolution**: Avro enforces backward/forward compatibility via Schema Registry, preventing breaking changes. (3) **Performance**: Binary serialization is 3x faster than JSON parsing. The trade-off is reduced human readability, but this is mitigated by Schema Registry UI tools and Kafka CLI with Avro support.

### Q2: When would you choose Protobuf over Avro for Kafka?

**Answer**: Choose Protobuf when: (1) You're already using gRPC and want consistent schema definitions across RPC and messaging. (2) You need strong cross-language support (Protobuf's code generation is excellent for Go, C++, Python). (3) Your team prefers the `.proto` file format over JSON-based Avro schemas. (4) You're in the Google Cloud ecosystem. Both formats are binary, similarly sized, and support Schema Registry. The choice often comes down to existing ecosystem investments.

### Q3: How do you handle a consumer that encounters a message it can't deserialize?

**Answer**: Use Spring Kafka's `ErrorHandlingDeserializer` wrapper. It catches deserialization exceptions and passes them to the error handler instead of crashing the consumer. The error handler can then send the problematic record to a dead letter topic for investigation. This is critical for the "poison pill" problem where one bad message can block an entire consumer group.

---

*Next: [02-avro-deep-dive.md](./02-avro-deep-dive.md) - Apache Avro Deep Dive*

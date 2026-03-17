# Apache Avro Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [What is Avro?](#what-is-avro)
3. [Avro Schema Language](#avro-schema-language)
4. [Primitive and Complex Types](#primitive-and-complex-types)
5. [Schema Definition Examples](#schema-definition-examples)
6. [Code Generation](#code-generation)
7. [GenericRecord vs SpecificRecord](#genericrecord-vs-specificrecord)
8. [Avro Serialization Internals](#serialization-internals)
9. [Avro with Kafka](#avro-with-kafka)
10. [Spring Boot Integration](#spring-boot-integration)
11. [Logical Types](#logical-types)
12. [Common Mistakes](#common-mistakes)
13. [Best Practices](#best-practices)
14. [Interview Questions](#interview-questions)

---

## Introduction

Apache Avro is a row-oriented, binary serialization framework developed within the Apache Hadoop project. It has become the de facto standard for Kafka message serialization due to its compact binary format, rich schema support, and first-class integration with Confluent Schema Registry.

---

## What is Avro?

```
Avro's Key Properties:

1. SCHEMA-BASED: Every piece of data has a schema
   ┌─────────────────────────────────────────┐
   │ Schema: {"type":"record", "fields":[..]}│
   │ Data:   compact binary bytes            │
   └─────────────────────────────────────────┘

2. BINARY FORMAT: No field names in the data
   JSON:  {"name":"John","age":30}  = 26 bytes
   Avro:  [8, J, o, h, n, 60]      = 6 bytes
   (Field names come from the schema, not the data)

3. SCHEMA EVOLUTION: Add/remove fields safely
   Schema V1: {name, age}
   Schema V2: {name, age, email}  ← Backward compatible
   Old consumers can still read V2 data (ignore email)
   New consumers can still read V1 data (email = default)

4. CODE GENERATION (Optional):
   Schema → Java class with type-safe getters/setters
   OR use GenericRecord for dynamic access
```

---

## Avro Schema Language

### Schema Defined in JSON

```json
{
  "type": "record",
  "name": "OrderCreatedEvent",
  "namespace": "com.example.events.order",
  "doc": "Published when a new order is created",
  "fields": [
    {
      "name": "orderId",
      "type": "string",
      "doc": "Unique order identifier"
    },
    {
      "name": "customerId",
      "type": "string",
      "doc": "Customer who placed the order"
    },
    {
      "name": "totalAmount",
      "type": {
        "type": "bytes",
        "logicalType": "decimal",
        "precision": 10,
        "scale": 2
      },
      "doc": "Order total in base currency"
    },
    {
      "name": "currency",
      "type": "string",
      "default": "USD"
    },
    {
      "name": "items",
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "OrderItem",
          "fields": [
            {"name": "productId", "type": "string"},
            {"name": "quantity", "type": "int"},
            {"name": "unitPrice", "type": "double"}
          ]
        }
      }
    },
    {
      "name": "status",
      "type": {
        "type": "enum",
        "name": "OrderStatus",
        "symbols": ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED"]
      }
    },
    {
      "name": "metadata",
      "type": ["null", {
        "type": "map",
        "values": "string"
      }],
      "default": null,
      "doc": "Optional key-value metadata"
    },
    {
      "name": "createdAt",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    }
  ]
}
```

---

## Primitive and Complex Types

```
Avro Type System:

PRIMITIVE TYPES:
┌──────────┬────────────────────────────────────────┐
│ Type     │ Description                            │
├──────────┼────────────────────────────────────────┤
│ null     │ No value                               │
│ boolean  │ true/false                             │
│ int      │ 32-bit signed integer                  │
│ long     │ 64-bit signed integer                  │
│ float    │ 32-bit IEEE 754 floating-point         │
│ double   │ 64-bit IEEE 754 floating-point         │
│ bytes    │ Sequence of 8-bit unsigned bytes        │
│ string   │ Unicode character sequence              │
└──────────┴────────────────────────────────────────┘

COMPLEX TYPES:
┌──────────┬────────────────────────────────────────┐
│ Type     │ Description                            │
├──────────┼────────────────────────────────────────┤
│ record   │ Named fields (like a class)            │
│ enum     │ Set of named values                    │
│ array    │ Ordered collection of items            │
│ map      │ Key-value pairs (keys are strings)     │
│ union    │ One of several types (for nullability)  │
│ fixed    │ Fixed-size byte array                  │
└──────────┴────────────────────────────────────────┘

LOGICAL TYPES (semantic meaning on top of primitive):
┌────────────────────┬──────────────┬──────────────────┐
│ Logical Type       │ Base Type    │ Example          │
├────────────────────┼──────────────┼──────────────────┤
│ decimal            │ bytes/fixed  │ BigDecimal       │
│ date               │ int          │ Days since epoch │
│ time-millis        │ int          │ Millis from midnight│
│ timestamp-millis   │ long         │ Unix timestamp ms│
│ timestamp-micros   │ long         │ Unix timestamp μs│
│ uuid               │ string       │ UUID string      │
└────────────────────┴──────────────┴──────────────────┘
```

---

## Code Generation

### Maven Plugin Configuration

```xml
<plugin>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro-maven-plugin</artifactId>
    <version>1.11.3</version>
    <executions>
        <execution>
            <phase>generate-sources</phase>
            <goals>
                <goal>schema</goal>
            </goals>
            <configuration>
                <sourceDirectory>
                    ${project.basedir}/src/main/avro
                </sourceDirectory>
                <outputDirectory>
                    ${project.build.directory}/generated-sources/avro
                </outputDirectory>
                <stringType>String</stringType>
                <fieldVisibility>PRIVATE</fieldVisibility>
            </configuration>
        </execution>
    </executions>
</plugin>
```

### Generated Class Usage

```java
// Using generated SpecificRecord class
OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
    .setOrderId("ord-123")
    .setCustomerId("cust-456")
    .setTotalAmount(new BigDecimal("99.99"))
    .setCurrency("USD")
    .setItems(List.of(
        OrderItem.newBuilder()
            .setProductId("prod-789")
            .setQuantity(2)
            .setUnitPrice(49.995)
            .build()
    ))
    .setStatus(OrderStatus.PENDING)
    .setCreatedAt(Instant.now().toEpochMilli())
    .build();

// Type-safe: setOrderId(123) would be a COMPILE ERROR
```

---

## GenericRecord vs SpecificRecord

```
┌─────────────────┬─────────────────────┬─────────────────────┐
│ Aspect          │ GenericRecord       │ SpecificRecord      │
├─────────────────┼─────────────────────┼─────────────────────┤
│ Type safety     │ No (runtime errors) │ Yes (compile-time)  │
│ Code generation │ Not needed          │ Required            │
│ Flexibility     │ High (any schema)   │ Fixed to schema     │
│ Performance     │ Slightly slower     │ Faster              │
│ Use case        │ Generic processors  │ Domain services     │
│ Refactoring     │ Risky               │ IDE support         │
│ Build process   │ Simple              │ Needs code gen step │
└─────────────────┴─────────────────────┴─────────────────────┘
```

### GenericRecord Example

```java
// No code generation needed — schema at runtime
Schema schema = new Schema.Parser().parse(new File("order.avsc"));

GenericRecord record = new GenericData.Record(schema);
record.put("orderId", "ord-123");
record.put("customerId", "cust-456");
record.put("totalAmount", ByteBuffer.wrap(
    new BigDecimal("99.99").unscaledValue().toByteArray()));
// No compile-time checking — "ordreId" typo would be a RUNTIME error
```

---

## Avro with Kafka

### How Avro + Schema Registry Works

```
Producer sends an Avro message:

1. Producer has Avro schema for OrderCreatedEvent
2. Producer registers schema with Schema Registry (if not exists)
3. Schema Registry returns schema ID (e.g., 42)
4. Producer serializes: [magic byte][schema ID: 42][avro binary data]
5. Message sent to Kafka (just bytes)

Consumer reads the message:
1. Consumer reads bytes from Kafka
2. Parses magic byte and schema ID (42)
3. Fetches schema #42 from Schema Registry (cached locally)
4. Deserializes Avro binary data using the schema
5. Returns Java object

┌──────────┐   register   ┌─────────────────┐
│ Producer │─────────────►│ Schema Registry │
│          │◄────────────│  (schema ID=42) │
│          │   schema ID  └─────────────────┘
│          │                      ▲
│          │──── [0][42][data] ──►│ Kafka │
└──────────┘                      │       │
                                  └───────┘
                                      │
┌──────────┐   fetch ID=42  ┌────────┴────────┐
│ Consumer │────────────────►│ Schema Registry │
│          │◄───────────────│  (returns schema)│
│          │                 └─────────────────┘
└──────────┘

Message wire format:
┌──────┬──────────┬───────────────────────────┐
│ 0x00 │ 4 bytes  │ Avro binary encoded data  │
│magic │schema ID │                           │
└──────┴──────────┴───────────────────────────┘
```

---

## Spring Boot Integration

### Dependencies

```xml
<dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-avro-serializer</artifactId>
    <version>7.6.0</version>
</dependency>
<dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-schema-registry-client</artifactId>
    <version>7.6.0</version>
</dependency>
```

### Application Properties

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      properties:
        schema.registry.url: ${SCHEMA_REGISTRY_URL}
        auto.register.schemas: true
        use.latest.version: true
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer
      properties:
        schema.registry.url: ${SCHEMA_REGISTRY_URL}
        specific.avro.reader: true  # Use SpecificRecord instead of GenericRecord
```

### Producer

```java
@Service
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    public void publishOrderCreated(Order order) {
        OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
            .setOrderId(order.getId())
            .setCustomerId(order.getCustomerId())
            .setTotalAmount(order.getTotalAmount())
            .setCurrency("USD")
            .setItems(mapItems(order.getItems()))
            .setStatus(OrderStatus.PENDING)
            .setCreatedAt(Instant.now().toEpochMilli())
            .build();

        kafkaTemplate.send("order.events", order.getId(), event)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Failed to publish order event", ex);
                }
            });
    }
}
```

### Consumer

```java
@Component
@Slf4j
public class OrderEventConsumer {

    @KafkaListener(topics = "order.events", groupId = "payment-service")
    public void handleOrderCreated(OrderCreatedEvent event) {
        // Type-safe access to Avro fields
        log.info("Processing order: {} for customer: {} amount: {}",
            event.getOrderId(),
            event.getCustomerId(),
            event.getTotalAmount());

        // Process the order...
    }
}
```

---

## Logical Types

```
Logical types add semantic meaning to primitive types:

Date (days since Unix epoch):
  Schema: {"type": "int", "logicalType": "date"}
  Java:   LocalDate

Time (milliseconds from midnight):
  Schema: {"type": "int", "logicalType": "time-millis"}
  Java:   LocalTime

Timestamp (milliseconds since epoch):
  Schema: {"type": "long", "logicalType": "timestamp-millis"}
  Java:   Instant

Decimal (precise decimal numbers):
  Schema: {"type": "bytes", "logicalType": "decimal",
           "precision": 10, "scale": 2}
  Java:   BigDecimal

UUID:
  Schema: {"type": "string", "logicalType": "uuid"}
  Java:   UUID
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Using `double` for money | Floating point errors | Use `decimal` logical type |
| No default values for new fields | Breaks backward compatibility | Always set defaults |
| Union types without null first | Convention violation | `["null", "string"]` not `["string", "null"]` |
| Not using logical types | Lose semantic meaning | Use timestamp, date, decimal |
| Schema not in version control | Lost schema history | Store .avsc files in git |
| Auto-register in production | Schema changes bypass review | Disable auto-register in prod |

---

## Best Practices

1. **Store schemas in version control** — `.avsc` files alongside your code.
2. **Use SpecificRecord for domain services** — type safety prevents bugs.
3. **Use GenericRecord for generic tools** — schema-agnostic processors.
4. **Always set defaults for optional fields** — enables schema evolution.
5. **Use logical types** — `timestamp-millis` not raw `long`.
6. **Disable auto-register in production** — schemas should go through review.
7. **Namespace your schemas** — `com.company.domain.EventName`.
8. **Document every field** — use the `doc` attribute.

---

## Interview Questions

### Q1: How does Avro achieve such small message sizes compared to JSON?

**Answer**: Avro doesn't include field names in the serialized data. The schema (which contains field names) is stored once in the Schema Registry. Each message only contains a 5-byte header (magic byte + 4-byte schema ID) plus the binary-encoded field values. JSON, by contrast, repeats field names in every single message. For a message with 10 fields, this can reduce size by 60-70%.

### Q2: What is the difference between GenericRecord and SpecificRecord?

**Answer**: GenericRecord provides dynamic access to fields by name (like a Map) without code generation, making it flexible but not type-safe. SpecificRecord is generated from Avro schemas and provides type-safe Java getters/setters. Use SpecificRecord for domain services where type safety matters, and GenericRecord for generic tools that process any schema.

### Q3: How does Avro handle null values?

**Answer**: Avro uses union types for nullable fields. A field like `{"name": "email", "type": ["null", "string"], "default": null}` can hold either null or a string. The convention is to put `null` first in the union. Unlike JSON where any field can be null, Avro requires explicit declaration of nullability, which prevents accidental null values.

---

*Next: [03-schema-registry.md](./03-schema-registry.md) - Confluent Schema Registry*

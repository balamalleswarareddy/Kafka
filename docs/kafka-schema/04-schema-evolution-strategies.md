# Schema Evolution Strategies

## Table of Contents
1. [Introduction](#introduction)
2. [Why Schema Evolution is Critical](#why-schema-evolution)
3. [Evolution Rules by Compatibility Mode](#evolution-rules)
4. [Safe Schema Changes](#safe-schema-changes)
5. [Unsafe Schema Changes](#unsafe-schema-changes)
6. [Migration Strategies](#migration-strategies)
7. [Handling Breaking Changes](#handling-breaking-changes)
8. [Multi-Version Consumer](#multi-version-consumer)
9. [Schema Evolution in Practice](#schema-evolution-in-practice)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Schema evolution is the process of changing a data schema over time while maintaining compatibility with existing producers and consumers. In Kafka, where producers and consumers deploy independently, schema evolution is critical for system stability.

---

## Why Schema Evolution is Critical

```
Real-World Scenario:

Your system has been running for 2 years.
OrderCreatedEvent V1 has been in production since day 1.

  V1: {orderId, customerId, amount, items}

Now the business needs a 'currency' field.
You have:
  - 50 producer instances (across 5 services) publishing V1
  - 30 consumer instances (across 10 services) reading V1
  - 2 years of V1 data in Kafka (retention = 90 days)

You CANNOT:
  ✗ Upgrade all 80 instances simultaneously
  ✗ Delete old data from Kafka
  ✗ Force all teams to upgrade at the same time

You MUST:
  ✓ Add 'currency' field in a COMPATIBLE way
  ✓ Allow V1 producers to coexist with V2 consumers
  ✓ Allow V2 producers to coexist with V1 consumers
  ✓ Both old and new data must be readable
```

---

## Evolution Rules by Compatibility Mode

### BACKWARD Compatibility (Default)

```
Rule: New consumer can read old producer's data

ALLOWED:
  ✓ Add a field WITH a default value
    V1: {name, age}
    V2: {name, age, email default ""}
    → V2 consumer reads V1 data: email = "" (default)

  ✓ Remove a field (consumer ignores it)
    V1: {name, age, phone}
    V2: {name, age}
    → V2 consumer reads V1 data: ignores phone

NOT ALLOWED:
  ✗ Add a required field without default
    V1: {name, age}
    V2: {name, age, email}  ← No default!
    → V2 consumer reads V1 data: what's email? CRASH!

  ✗ Change field type
    V1: {age: int}
    V2: {age: string}
    → Incompatible types

Upgrade order: Consumers first, then producers
```

### FORWARD Compatibility

```
Rule: Old consumer can read new producer's data

ALLOWED:
  ✓ Add a field (old consumer ignores unknown fields)
    V1 consumer reads V2 data: ignores new fields

  ✓ Remove a field WITH a default value
    V1: {name, age, email default ""}
    V2: {name, age}
    → V1 consumer reads V2 data: email = "" (default from V1 schema)

NOT ALLOWED:
  ✗ Remove a required field (without default)
    V1: {name, age}
    V2: {name}
    → V1 consumer reads V2 data: where's age? CRASH!

Upgrade order: Producers first, then consumers
```

### FULL Compatibility (RECOMMENDED)

```
Rule: Both backward AND forward — any upgrade order

ALLOWED (ONLY these):
  ✓ Add a field with a default value
  ✓ Remove a field with a default value

NOT ALLOWED:
  ✗ Add a required field
  ✗ Remove a required field
  ✗ Change types
  ✗ Rename fields

Upgrade order: Any order (safest)
```

---

## Safe Schema Changes

### Adding an Optional Field

```json
// V1 (original)
{
  "type": "record",
  "name": "OrderEvent",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "amount", "type": "double"}
  ]
}

// V2 (add currency with default)
{
  "type": "record",
  "name": "OrderEvent",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "currency", "type": "string", "default": "USD"}
  ]
}

// Safe under: BACKWARD, FORWARD, FULL ✓
```

### Adding a Nullable Field

```json
// V2: Add optional email (nullable)
{
  "name": "email",
  "type": ["null", "string"],
  "default": null
}

// Safe under: BACKWARD, FULL ✓
// V1 data read by V2: email = null (default)
```

### Removing a Field with Default

```json
// V1: Has phone with default
{
  "name": "phone",
  "type": "string",
  "default": ""
}

// V2: Remove phone field entirely
// V1 consumer reads V2 data: phone = "" (from V1 schema default)

// Safe under: FORWARD, FULL ✓
```

---

## Unsafe Schema Changes

### Renaming a Field

```json
// V1
{"name": "customerName", "type": "string"}

// V2 — RENAMING IS BREAKING
{"name": "customer_name", "type": "string"}

// Avro has no rename concept. This is treated as:
// - Removing 'customerName' (V1 field)
// - Adding 'customer_name' (new field)
// Consumers reading old data won't find 'customer_name'

// SOLUTION: Use aliases
{
  "name": "customer_name",
  "type": "string",
  "aliases": ["customerName"]
}
```

### Changing Field Type

```json
// V1
{"name": "age", "type": "int"}

// V2 — CHANGING TYPE IS BREAKING
{"name": "age", "type": "string"}

// SOLUTION: Limited promotions are allowed in Avro:
// int → long → float → double (widening)
// These are backward compatible if using Schema Registry
```

---

## Migration Strategies

### Strategy 1: Expand and Contract

```
For changes that can't be done in one step:

Phase 1 — EXPAND: Add new field, keep old field
  V1: {userName}
  V2: {userName, fullName default ""}
  → Both fields populated by producers

Phase 2 — MIGRATE: All consumers read new field
  → Verify all consumers use fullName

Phase 3 — CONTRACT: Remove old field
  V3: {fullName}
  → Old field removed (safe because no consumer uses it)

Timeline:
  Week 1: Deploy V2 schema (expand)
  Week 2-3: Upgrade all consumers to read fullName
  Week 4: Deploy V3 schema (contract)
```

### Strategy 2: New Topic

```
For major schema changes that can't be evolved:

1. Create new topic: order.events.v2
2. Deploy new producers to write to v2 topic
3. Run a migration consumer:
   - Reads from order.events (v1)
   - Transforms to new schema
   - Writes to order.events.v2
4. Migrate consumers to v2 topic
5. Decommission v1 topic

Pros: Clean break, no compatibility constraints
Cons: Temporary duplicate topics, migration complexity
```

### Strategy 3: Dual Publishing

```
During transition, publish to both schemas:

Producer:
  1. Serialize as V1 → publish to order.events
  2. Serialize as V2 → publish to order.events.v2

Old consumers: Continue reading from order.events (V1)
New consumers: Read from order.events.v2

After migration:
  Stop publishing to V1 topic
  Decommission V1 consumers
```

---

## Handling Breaking Changes

```
Sometimes you MUST make a breaking change.
Here's the safest approach:

┌──────────────────────────────────────────────────────────┐
│ Step 1: Create new subject with new compatibility       │
│   POST /config/order.events.v2-value                    │
│   {"compatibility": "NONE"}  (temporarily)              │
│                                                          │
│ Step 2: Register breaking schema on new subject         │
│   POST /subjects/order.events.v2-value/versions         │
│                                                          │
│ Step 3: Set proper compatibility on new subject         │
│   PUT /config/order.events.v2-value                     │
│   {"compatibility": "FULL_TRANSITIVE"}                  │
│                                                          │
│ Step 4: Migrate producers and consumers                  │
│                                                          │
│ Step 5: Decommission old topic and subject              │
└──────────────────────────────────────────────────────────┘
```

---

## Multi-Version Consumer

```java
@Component
@Slf4j
public class MultiVersionOrderConsumer {

    @KafkaListener(topics = "order.events")
    public void handleOrder(ConsumerRecord<String, GenericRecord> record) {
        GenericRecord event = record.value();
        int schemaVersion = getSchemaVersion(record);

        switch (schemaVersion) {
            case 1 -> processV1(event);
            case 2 -> processV2(event);
            case 3 -> processV3(event);
            default -> {
                log.warn("Unknown schema version: {}. Attempting latest.",
                    schemaVersion);
                processLatest(event);
            }
        }
    }

    private void processV1(GenericRecord event) {
        String orderId = event.get("orderId").toString();
        double amount = (double) event.get("amount");
        String currency = "USD"; // V1 doesn't have currency, use default
        processOrder(orderId, amount, currency);
    }

    private void processV2(GenericRecord event) {
        String orderId = event.get("orderId").toString();
        double amount = (double) event.get("amount");
        String currency = event.get("currency").toString();
        processOrder(orderId, amount, currency);
    }
}
```

---

## Schema Evolution in Practice

```
Real E-commerce Schema Evolution Timeline:

Month 1: OrderCreatedEvent V1
  {orderId, customerId, amount, items[]}

Month 3: Add payment method (backward compatible)
  {orderId, customerId, amount, items[], paymentMethod default "CARD"}

Month 6: Add currency support (backward compatible)
  {orderId, customerId, amount, items[], paymentMethod default "CARD",
   currency default "USD"}

Month 9: Add nullable shipping address
  {orderId, customerId, amount, items[], paymentMethod default "CARD",
   currency default "USD", shippingAddress: ["null", "Address"] default null}

Month 12: Need to rename 'amount' to 'totalAmount'
  → Use expand-and-contract strategy
  → V5: Add totalAmount, keep amount
  → V6: Remove amount (after all consumers migrated)

Month 18: Major restructuring needed
  → Create order.events.v2 topic with new schema
  → Migrate producers and consumers
  → Decommission order.events.v1
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Adding fields without defaults | Breaks backward compat | Always set defaults |
| Removing required fields | Breaks forward compat | Only remove fields with defaults |
| Not testing compat in CI | Breaking changes reach prod | Automated compat tests |
| Using NONE in production | No safety net | Use FULL_TRANSITIVE |
| Renaming fields directly | Breaks deserialization | Use aliases or expand-contract |
| Changing field types | Incompatible schemas | Use Avro's promotion rules or new topic |

---

## Best Practices

1. **FULL_TRANSITIVE compatibility** for all production topics.
2. **Always add defaults** to new fields.
3. **Never rename fields** — use aliases or expand-contract.
4. **Test compatibility in CI** before merging schema changes.
5. **Document every schema change** with a changelog.
6. **Plan for the long term** — think about future evolution when designing V1.
7. **Use nullable fields** (`["null", "type"]`) for truly optional data.
8. **Communicate schema changes** to all consuming teams.

---

## Interview Questions

### Q1: You need to add a required field to an Avro schema. How do you do it safely?

**Answer**: You can't add a truly required field to an existing schema under BACKWARD or FULL compatibility. Instead:
1. Add the field with a sensible default value.
2. Update producers to always populate the field.
3. Update consumers to use the field (they'll see the default for old messages).
4. If a default doesn't make sense, use a sentinel value or nullable union type with post-processing validation.

### Q2: How do you handle a schema change that requires renaming a field?

**Answer**: Avro doesn't support direct renames. Options:
1. **Aliases**: Add `"aliases": ["oldName"]` to the new field. Avro will map old data's `oldName` to the new field name during deserialization.
2. **Expand-and-contract**: Add the new field (V2), populate both old and new in producers, migrate consumers to new field, then remove old field (V3).
3. **New topic**: For major restructuring, create a new topic with the new schema.

### Q3: What is transitive compatibility and why does it matter?

**Answer**: Transitive compatibility checks the new schema against ALL previous versions, not just the latest one. Non-transitive only checks against the immediately preceding version. Transitive matters because consumers might be reading very old data (from Kafka retention or replaying). If V3 is compatible with V2 but not V1, a consumer running V3 schema could fail on V1 data that's still in Kafka.

---

*Next: [05-schema-registry-spring-boot.md](./05-schema-registry-spring-boot.md) - Schema Registry with Spring Boot*

# The Strangler Fig Pattern - Migrating Legacy Systems with Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [What is the Strangler Fig Pattern?](#what-is-the-strangler-fig-pattern)
3. [Why Kafka for Migration?](#why-kafka-for-migration)
4. [Architecture](#architecture)
5. [Migration Phases](#migration-phases)
6. [Phase 1: Capture — CDC from the Monolith](#phase-1-capture)
7. [Phase 2: Transform — Building New Services](#phase-2-transform)
8. [Phase 3: Redirect — Routing Traffic](#phase-3-redirect)
9. [Phase 4: Retire — Removing the Monolith](#phase-4-retire)
10. [Spring Boot Implementation](#spring-boot-implementation)
11. [Data Migration Strategies](#data-migration-strategies)
12. [Handling the Transition Period](#handling-transition)
13. [Common Mistakes](#common-mistakes)
14. [Best Practices](#best-practices)
15. [Interview Questions](#interview-questions)

---

## Introduction

The Strangler Fig Pattern, named after the strangler fig tree that grows around and eventually replaces its host tree, is an incremental migration strategy for decomposing a monolithic application into microservices. Kafka serves as the integration backbone, allowing old and new systems to coexist during the migration.

---

## What is the Strangler Fig Pattern?

```
The Strangler Fig in Nature:
  1. A seed lands on a host tree
  2. The fig grows roots AROUND the host
  3. Over time, the fig replaces the host
  4. The original tree dies, leaving only the fig

Applied to Software:
  1. New microservices are built alongside the monolith
  2. Kafka connects old and new systems
  3. Traffic is gradually routed to new services
  4. The monolith is eventually decommissioned

┌──────────────────────────────────────────────────────────┐
│ Phase 1: Monolith dominates                              │
│ ┌─────────────────────────────────────────┐              │
│ │             MONOLITH (100%)             │              │
│ └─────────────────────────────────────────┘              │
│                                                          │
│ Phase 2: Microservices emerge                            │
│ ┌──────────────────────────┐ ┌──────────┐               │
│ │     MONOLITH (70%)       │ │ NEW (30%)│               │
│ └──────────────────────────┘ └──────────┘               │
│              ▲                    ▲                       │
│              └────── KAFKA ──────┘                       │
│                                                          │
│ Phase 3: Migration accelerates                           │
│ ┌──────────┐ ┌──────────────────────────┐               │
│ │MONO (20%)│ │     NEW SERVICES (80%)   │               │
│ └──────────┘ └──────────────────────────┘               │
│                                                          │
│ Phase 4: Monolith retired                                │
│              ┌──────────────────────────────────────┐    │
│              │        NEW SERVICES (100%)           │    │
│              └──────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────┘
```

---

## Why Kafka for Migration?

```
Kafka as the Migration Backbone:

1. DECOUPLING: Monolith and microservices don't call each other directly.
   They communicate through Kafka topics.

2. DATA SYNCHRONIZATION: CDC from monolith DB → Kafka → New service DBs
   Both systems stay in sync during migration.

3. DUAL WRITES AVOIDED: Monolith writes to its DB; CDC captures changes.
   New services consume from Kafka. No dual-write risk.

4. TRAFFIC ROUTING: Kafka enables gradual traffic shifting.
   Start with 5% to new service, increase as confidence grows.

5. ROLLBACK: If new service fails, route traffic back to monolith.
   Kafka keeps data flowing to both systems.

┌──────────┐    CDC     ┌───────┐    Consume    ┌──────────┐
│ Monolith │───────────►│ Kafka │──────────────►│   New    │
│   (DB)   │            │       │               │ Service  │
└──────────┘            └───────┘               └──────────┘
     ▲                      ▲                        │
     │                      └── New events ──────────┘
     │
     └── Old traffic (gradually reduced)
```

---

## Migration Phases

### Overview

```
┌────────┬──────────────┬─────────────────────────────────────┐
│ Phase  │ Name         │ Description                         │
├────────┼──────────────┼─────────────────────────────────────┤
│ 1      │ Capture      │ Set up CDC from monolith DB         │
│        │              │ Stream changes to Kafka              │
├────────┼──────────────┼─────────────────────────────────────┤
│ 2      │ Transform    │ Build new microservices              │
│        │              │ Consume from Kafka, build own DB     │
├────────┼──────────────┼─────────────────────────────────────┤
│ 3      │ Redirect     │ Route traffic to new services        │
│        │              │ Start with small %, increase         │
├────────┼──────────────┼─────────────────────────────────────┤
│ 4      │ Retire       │ Decommission monolith components    │
│        │              │ Remove CDC, clean up                 │
└────────┴──────────────┴─────────────────────────────────────┘
```

---

## Phase 1: Capture — CDC from the Monolith

```
Set up Change Data Capture to stream monolith DB changes to Kafka:

┌──────────────┐     Postgres WAL     ┌──────────────┐     Kafka Topics
│  Monolith    │ ───────────────────► │  Debezium    │ ──────────────►
│  Database    │     (unchanged!)     │  Connector   │     orders.*
│  (Postgres)  │                      └──────────────┘     customers.*
└──────────────┘                                           products.*

Key: The monolith code is NOT modified.
     Debezium reads the database WAL (Write-Ahead Log).
     No risk of breaking the monolith.
```

### Debezium Configuration

```json
{
  "name": "monolith-cdc-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "monolith-db",
    "database.port": "5432",
    "database.user": "debezium_reader",
    "database.password": "${secrets:db-password}",
    "database.dbname": "monolith",
    "database.server.name": "legacy",
    "table.include.list": "public.orders,public.customers,public.products",
    "publication.autocreate.mode": "filtered",
    "slot.name": "debezium_migration",
    "transforms": "route",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "legacy.public.(.*)",
    "transforms.route.replacement": "legacy.$1",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter"
  }
}
```

---

## Phase 2: Transform — Building New Services

```
New microservices consume CDC events and build their own databases:

Kafka Topics:
  legacy.orders ──────────────┐
  legacy.customers ───────────┤
  legacy.products ────────────┤
                              │
                              ▼
               ┌──────────────────────┐
               │   Data Transformer   │
               │   (Consumes CDC,     │
               │    transforms to     │
               │    new schema)       │
               └──────────┬───────────┘
                          │
               ┌──────────┼──────────┐
               ▼          ▼          ▼
         ┌──────────┐┌──────────┐┌──────────┐
         │  Order   ││ Customer ││ Product  │
         │ Service  ││ Service  ││ Service  │
         │  (new)   ││  (new)   ││  (new)   │
         └──────────┘└──────────┘└──────────┘
```

### Data Transformer

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class LegacyOrderTransformer {

    private final NewOrderRepository newOrderRepo;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "legacy.orders",
        groupId = "order-service-migration")
    public void transformLegacyOrder(ConsumerRecord<String, String> record) {
        JsonNode cdcEvent = objectMapper.readTree(record.value());
        String operation = cdcEvent.get("op").asText(); // c=create, u=update, d=delete

        JsonNode after = cdcEvent.get("after");

        switch (operation) {
            case "c", "r" -> { // create or snapshot read
                NewOrder order = transformToNewSchema(after);
                newOrderRepo.save(order);
                log.info("Migrated order: {}", order.getId());
            }
            case "u" -> {
                NewOrder order = transformToNewSchema(after);
                newOrderRepo.save(order); // Upsert
            }
            case "d" -> {
                String orderId = cdcEvent.get("before")
                    .get("id").asText();
                newOrderRepo.deleteById(orderId);
            }
        }
    }

    private NewOrder transformToNewSchema(JsonNode legacy) {
        // Transform legacy schema to new schema
        return NewOrder.builder()
            .id(legacy.get("id").asText())
            .customerId(legacy.get("customer_id").asText())
            // Legacy stores amount in cents, new schema uses decimal
            .totalAmount(new BigDecimal(legacy.get("amount_cents").asInt())
                .divide(new BigDecimal(100)))
            // Legacy uses integer status codes, new uses enums
            .status(mapLegacyStatus(legacy.get("status").asInt()))
            // New field with default
            .source("legacy-migration")
            .migratedAt(Instant.now())
            .build();
    }

    private OrderStatus mapLegacyStatus(int legacyStatus) {
        return switch (legacyStatus) {
            case 0 -> OrderStatus.PENDING;
            case 1 -> OrderStatus.CONFIRMED;
            case 2 -> OrderStatus.SHIPPED;
            case 3 -> OrderStatus.DELIVERED;
            case 9 -> OrderStatus.CANCELLED;
            default -> OrderStatus.UNKNOWN;
        };
    }
}
```

---

## Phase 3: Redirect — Routing Traffic

```
API Gateway routes traffic between monolith and new services:

┌──────────┐
│  Client  │
└────┬─────┘
     │
     ▼
┌──────────────────┐
│   API Gateway    │  ◄── Feature flags control routing
│ (Kong / Envoy)   │
└────┬────────┬────┘
     │        │
     │ 20%    │ 80%
     ▼        ▼
┌────────┐ ┌──────────┐
│Monolith│ │   New    │
│        │ │ Service  │
└────────┘ └──────────┘

Gradual rollout:
  Week 1:  5% to new service (canary)
  Week 2: 25% to new service
  Week 3: 50% to new service
  Week 4: 90% to new service
  Week 5: 100% to new service
  Week 6: Decommission monolith endpoint
```

### Feature Flag Based Routing

```java
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderRoutingController {

    private final MonolithOrderClient monolithClient;
    private final NewOrderService newOrderService;
    private final FeatureFlagService featureFlags;

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(
            @PathVariable String orderId) {

        if (featureFlags.isEnabled("use-new-order-service",
                orderId)) {
            // Route to new service
            return ResponseEntity.ok(
                newOrderService.getOrder(orderId));
        } else {
            // Route to monolith
            return ResponseEntity.ok(
                monolithClient.getOrder(orderId));
        }
    }

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @RequestBody CreateOrderRequest request) {

        if (featureFlags.isEnabled("use-new-order-service-write")) {
            return ResponseEntity.status(HttpStatus.CREATED)
                .body(newOrderService.createOrder(request));
        } else {
            return ResponseEntity.status(HttpStatus.CREATED)
                .body(monolithClient.createOrder(request));
        }
    }
}
```

---

## Phase 4: Retire — Removing the Monolith

```
Decommission Checklist:

□ All traffic routed to new services (100%)
□ New services stable for > 2 weeks
□ CDC connector stopped (no new data flowing)
□ Monolith database backed up
□ API Gateway routes cleaned up
□ Monitoring confirms zero traffic to monolith
□ Monolith endpoints return 410 Gone (grace period)
□ Monolith code archived
□ Monolith infrastructure decommissioned
□ Migration Kafka topics cleaned up (retention reduced)
□ Documentation updated
□ Team celebration! 
```

---

## Data Migration Strategies

### Strategy 1: Full Snapshot + CDC

```
For existing data:
  1. Take a consistent snapshot of monolith DB
  2. Load snapshot into new service DB (bulk import)
  3. Start CDC from the snapshot point
  4. CDC streams ongoing changes

Timeline:
  ┌──────────┬──────────────────────────────────┐
  │ Snapshot │     CDC (ongoing changes)        │
  │ (bulk)   │                                  │
  └──────────┴──────────────────────────────────┘
       ▲           ▲
       │           │
   T0: Start    T1: CDC catches up
       snapshot     (new service is now in sync)
```

### Strategy 2: CDC Only (Debezium Snapshot Mode)

```
Debezium can do an initial snapshot automatically:
  1. Debezium reads entire table (snapshot)
  2. Then switches to streaming WAL changes
  3. All events go to Kafka
  4. Consumer processes snapshot + live changes

Config:
  "snapshot.mode": "initial"  // Full table read first
```

### Strategy 3: Dual-Write During Migration

```
WARNING: This is risky and generally NOT recommended.
Use only when CDC is not possible.

Monolith writes to:
  1. Its own DB (as before)
  2. Kafka topic (new code added to monolith)

New service consumes from Kafka.

Risk: If Kafka write fails, monolith and new service diverge.
Mitigation: Use the Outbox pattern within the monolith.
```

---

## Handling the Transition Period

### Data Consistency Verification

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class MigrationVerifier {

    private final MonolithOrderClient monolithClient;
    private final NewOrderService newOrderService;

    // Run periodically during migration
    @Scheduled(fixedDelay = 60000) // Every minute
    public void verifyConsistency() {
        // Sample random orders
        List<String> sampleIds = getRandomOrderIds(100);

        int mismatches = 0;
        for (String orderId : sampleIds) {
            OrderResponse legacy = monolithClient.getOrder(orderId);
            OrderResponse newOrder = newOrderService.getOrder(orderId);

            if (!areEquivalent(legacy, newOrder)) {
                mismatches++;
                log.warn("Data mismatch for order {}: legacy={}, new={}",
                    orderId, legacy, newOrder);
            }
        }

        double mismatchRate = (double) mismatches / sampleIds.size() * 100;
        log.info("Migration verification: {}/{} mismatches ({}%)",
            mismatches, sampleIds.size(), mismatchRate);

        if (mismatchRate > 1.0) {
            alertService.alert("Migration mismatch rate above 1%!");
        }
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Big bang migration | High risk, long downtime | Use incremental strangler approach |
| No data verification | Silent data inconsistency | Run continuous verification |
| Cutting over too fast | Undetected issues in production | Gradual traffic shifting with canary |
| Not planning rollback | Stuck if new service fails | Always have a rollback plan |
| Modifying monolith DB schema | Breaks CDC and monolith | Use CDC on unchanged schema |
| Forgetting edge cases | Data loss for in-flight transactions | Handle in-flight requests during cutover |

---

## Best Practices

1. **Start with the least risky component** — migrate a simple, read-heavy service first.
2. **Use CDC, not dual writes** — CDC doesn't require monolith changes.
3. **Verify data continuously** — compare monolith and new service data regularly.
4. **Use feature flags** — control traffic routing without deployments.
5. **Plan for rollback** — you should be able to route back to the monolith instantly.
6. **Migrate reads before writes** — reads are lower risk.
7. **Keep the monolith running longer than you think** — decommission only after extended stability.
8. **Communicate with stakeholders** — migration affects everyone. Set expectations.
9. **Celebrate milestones** — decomposing a monolith is hard work. Acknowledge progress.

---

## Interview Questions

### Q1: Why is the Strangler Fig pattern preferred over a complete rewrite?

**Answer**: A complete rewrite (big bang) requires stopping all development on the monolith while the new system is built, which can take months or years. During this time, the monolith still needs maintenance and the business can't add features. The Strangler Fig pattern allows incremental migration: new features are built in microservices while the monolith continues to serve existing functionality. Risk is reduced because each migration step is small and reversible.

### Q2: How do you handle database schema differences between the monolith and new services?

**Answer**: The CDC events capture the monolith's schema. A transformation layer between Kafka and the new service converts the legacy schema to the new service's schema. This includes: renaming fields, changing data types (cents to decimal), mapping status codes to enums, splitting or combining fields, and adding default values for new fields. The transformer is a Kafka consumer that reads CDC events and writes to the new service's database in the new schema format.

### Q3: What happens to in-flight requests during the traffic cutover?

**Answer**: During the transition, both monolith and new service are running. The API Gateway routes based on feature flags. In-flight requests to the monolith complete normally. New requests go to the new service. CDC keeps both databases in sync. The key risk is write operations: if the monolith and new service both accept writes for the same entity, you can have conflicts. Solution: during cutover, route writes to ONE system (monolith OR new service) and route reads to both.

### Q4: How would you roll back if the new service has a critical bug during migration?

**Answer**: 
1. **Feature flag**: Flip the routing flag to send 100% traffic back to the monolith. This is instant.
2. **CDC continues**: The monolith's DB is still being updated via CDC, so the monolith has all the data.
3. **If new service accepted writes**: These writes need to be replayed to the monolith. Use Kafka to stream new service events back to the monolith.
4. **Key takeaway**: Bidirectional data flow (CDC from monolith + events from new service) enables rollback.

---

*This concludes the Kafka Design Patterns section. Next: [Schema Management](../kafka-schema/01-serialization-overview.md)*

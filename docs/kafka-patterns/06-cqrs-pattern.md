# CQRS Pattern with Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [What is CQRS?](#what-is-cqrs)
3. [Why CQRS with Kafka?](#why-cqrs-with-kafka)
4. [Architecture](#architecture)
5. [Implementation: Command Side](#command-side)
6. [Implementation: Query Side](#query-side)
7. [Spring Boot Implementation](#spring-boot-implementation)
8. [Eventual Consistency](#eventual-consistency)
9. [Multiple Read Models](#multiple-read-models)
10. [Rebuilding Read Models](#rebuilding-read-models)
11. [Performance Considerations](#performance-considerations)
12. [Common Mistakes](#common-mistakes)
13. [Best Practices](#best-practices)
14. [Interview Questions](#interview-questions)

---

## Introduction

Command Query Responsibility Segregation (CQRS) is a pattern that separates the read (query) and write (command) sides of an application into different models, often different databases. Kafka serves as the bridge between these two sides, propagating changes from the write model to one or more optimized read models.

---

## What is CQRS?

```
Traditional Architecture (Single Model):
┌─────────────┐     Read + Write      ┌──────────────┐
│   Client    │ ◄─────────────────── │   Service     │
│             │ ──────────────────► │   (One Model) │
└─────────────┘                      └──────┬───────┘
                                            │
                                     ┌──────┴───────┐
                                     │  PostgreSQL  │
                                     │  (One DB)    │
                                     └──────────────┘

Problem: Reads and writes have DIFFERENT requirements
  - Writes need: validation, consistency, normalization
  - Reads need: speed, denormalization, different projections
  - One model can't optimize for both


CQRS Architecture (Separate Models):
┌─────────────┐                      ┌──────────────┐
│   Client    │ ── Commands ────────►│ Command Side │
│             │                      │ (Write Model)│
│             │                      └──────┬───────┘
│             │                             │ Events
│             │                             ▼
│             │                      ┌──────────────┐
│             │                      │    Kafka     │
│             │                      └──────┬───────┘
│             │                             │ Consume
│             │                             ▼
│             │ ◄── Queries ─────────┌──────────────┐
└─────────────┘                      │  Query Side  │
                                     │ (Read Model) │
                                     └──────────────┘

Write model: PostgreSQL (normalized, consistent)
Read model:  Elasticsearch, Redis, or denormalized SQL views
```

---

## Why CQRS with Kafka?

```
Kafka is the perfect CQRS bridge:

1. DECOUPLING: Write side publishes events to Kafka.
   Read side consumes events independently.
   Neither knows about the other.

2. MULTIPLE CONSUMERS: Multiple read models consume
   the same events from Kafka simultaneously.
   
   ┌────────────┐     ┌──────────────────┐
   │            │────►│ SQL Read Model    │ (for detail pages)
   │   Kafka    │────►│ Elastic Read Model│ (for search)
   │  (events)  │────►│ Redis Read Model  │ (for dashboard)
   │            │────►│ Analytics Model   │ (for reporting)
   └────────────┘     └──────────────────┘

3. REPLAYABILITY: Can rebuild any read model by
   replaying events from Kafka.

4. SCALABILITY: Read and write sides scale independently.
```

---

## Architecture

### Full CQRS + Kafka Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         CQRS with Kafka                             │
│                                                                     │
│  COMMAND SIDE                    QUERY SIDE                         │
│  ┌──────────────┐               ┌──────────────┐                   │
│  │  REST API    │               │  REST API    │                   │
│  │  /commands   │               │  /queries    │                   │
│  └──────┬───────┘               └──────▲───────┘                   │
│         │                              │                           │
│  ┌──────▼───────┐               ┌──────┴───────┐                   │
│  │   Command    │               │    Query     │                   │
│  │   Handler    │               │   Handler    │                   │
│  └──────┬───────┘               └──────▲───────┘                   │
│         │                              │                           │
│  ┌──────▼───────┐               ┌──────┴───────┐                   │
│  │  Write DB    │               │   Read DB    │                   │
│  │ (PostgreSQL) │               │(Elasticsearch)│                  │
│  └──────┬───────┘               └──────▲───────┘                   │
│         │                              │                           │
│         │  Outbox / CDC         ┌──────┴───────┐                   │
│         └──────────────────────►│    Kafka     │                   │
│                                 │   Topics     │──────────────►    │
│                                 └──────────────┘  (other consumers)│
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Spring Boot Implementation

### Command Side — Write API

```java
@RestController
@RequestMapping("/api/commands/products")
@RequiredArgsConstructor
public class ProductCommandController {

    private final ProductCommandService commandService;

    @PostMapping
    public ResponseEntity<String> createProduct(
            @Valid @RequestBody CreateProductCommand cmd) {
        String productId = commandService.createProduct(cmd);
        return ResponseEntity.status(HttpStatus.CREATED).body(productId);
    }

    @PutMapping("/{id}/price")
    public ResponseEntity<Void> updatePrice(
            @PathVariable String id,
            @Valid @RequestBody UpdatePriceCommand cmd) {
        commandService.updatePrice(id, cmd);
        return ResponseEntity.ok().build();
    }

    @PutMapping("/{id}/stock")
    public ResponseEntity<Void> updateStock(
            @PathVariable String id,
            @Valid @RequestBody UpdateStockCommand cmd) {
        commandService.updateStock(id, cmd);
        return ResponseEntity.ok().build();
    }
}
```

### Command Service

```java
@Service
@RequiredArgsConstructor
@Transactional
public class ProductCommandService {

    private final ProductRepository productRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public String createProduct(CreateProductCommand cmd) {
        // Validate business rules
        if (cmd.price().compareTo(BigDecimal.ZERO) <= 0) {
            throw new InvalidCommandException("Price must be positive");
        }

        // Write to command-side DB (normalized)
        Product product = Product.builder()
            .id(UUID.randomUUID().toString())
            .name(cmd.name())
            .description(cmd.description())
            .price(cmd.price())
            .stockQuantity(cmd.initialStock())
            .category(cmd.category())
            .status(ProductStatus.ACTIVE)
            .createdAt(Instant.now())
            .build();

        productRepository.save(product);

        // Publish event via outbox (same transaction)
        publishEvent(product.getId(), "ProductCreated",
            new ProductCreatedEvent(
                product.getId(), product.getName(),
                product.getDescription(), product.getPrice(),
                product.getStockQuantity(), product.getCategory(),
                Instant.now()));

        return product.getId();
    }

    public void updatePrice(String productId, UpdatePriceCommand cmd) {
        Product product = productRepository.findById(productId)
            .orElseThrow(() -> new ProductNotFoundException(productId));

        BigDecimal oldPrice = product.getPrice();
        product.setPrice(cmd.newPrice());
        product.setUpdatedAt(Instant.now());
        productRepository.save(product);

        publishEvent(productId, "PriceUpdated",
            new PriceUpdatedEvent(productId, oldPrice,
                cmd.newPrice(), cmd.reason(), Instant.now()));
    }

    private void publishEvent(String aggregateId, String eventType,
            Object eventData) {
        OutboxEvent outbox = OutboxEvent.builder()
            .aggregateType("Product")
            .aggregateId(aggregateId)
            .eventType(eventType)
            .topic("product.events")
            .partitionKey(aggregateId)
            .payload(objectMapper.writeValueAsString(eventData))
            .build();
        outboxRepository.save(outbox);
    }
}
```

### Query Side — Read API

```java
@RestController
@RequestMapping("/api/queries/products")
@RequiredArgsConstructor
public class ProductQueryController {

    private final ProductReadModelRepository readModelRepo;

    @GetMapping("/{id}")
    public ResponseEntity<ProductReadModel> getProduct(
            @PathVariable String id) {
        return readModelRepo.findById(id)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/search")
    public ResponseEntity<List<ProductReadModel>> search(
            @RequestParam String query,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return ResponseEntity.ok(
            readModelRepo.search(query, PageRequest.of(page, size)));
    }

    @GetMapping("/category/{category}")
    public ResponseEntity<List<ProductReadModel>> byCategory(
            @PathVariable String category) {
        return ResponseEntity.ok(
            readModelRepo.findByCategory(category));
    }
}
```

### Read Model (Denormalized)

```java
@Document(indexName = "products")  // Elasticsearch
public class ProductReadModel {

    @Id
    private String id;
    private String name;
    private String description;
    private BigDecimal price;
    private BigDecimal previousPrice;    // Denormalized!
    private int stockQuantity;
    private String category;
    private String status;
    private boolean inStock;             // Computed!
    private double discount;             // Computed!
    private List<String> tags;           // Enriched from another service
    private double averageRating;        // Aggregated from reviews
    private int reviewCount;             // Aggregated from reviews
    private Instant lastUpdated;
}
```

### Projection Consumer (Builds Read Model)

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class ProductProjectionConsumer {

    private final ElasticsearchOperations esOperations;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "product.events",
        groupId = "product-read-model-projection")
    public void handleProductEvent(ConsumerRecord<String, String> record) {
        String eventType = new String(
            record.headers().lastHeader("eventType").value());

        switch (eventType) {
            case "ProductCreated" -> handleProductCreated(record.value());
            case "PriceUpdated" -> handlePriceUpdated(record.value());
            case "StockUpdated" -> handleStockUpdated(record.value());
            default -> log.debug("Ignoring event type: {}", eventType);
        }
    }

    private void handleProductCreated(String payload) {
        ProductCreatedEvent event = objectMapper.readValue(
            payload, ProductCreatedEvent.class);

        ProductReadModel readModel = new ProductReadModel();
        readModel.setId(event.productId());
        readModel.setName(event.name());
        readModel.setDescription(event.description());
        readModel.setPrice(event.price());
        readModel.setStockQuantity(event.stockQuantity());
        readModel.setCategory(event.category());
        readModel.setInStock(event.stockQuantity() > 0);
        readModel.setStatus("ACTIVE");
        readModel.setLastUpdated(event.timestamp());

        esOperations.save(readModel);
        log.info("Read model created for product: {}", event.productId());
    }

    private void handlePriceUpdated(String payload) {
        PriceUpdatedEvent event = objectMapper.readValue(
            payload, PriceUpdatedEvent.class);

        ProductReadModel existing = esOperations.get(
            event.productId(), ProductReadModel.class);

        if (existing != null) {
            existing.setPreviousPrice(event.oldPrice());
            existing.setPrice(event.newPrice());

            if (event.oldPrice().compareTo(BigDecimal.ZERO) > 0) {
                double discount = event.oldPrice()
                    .subtract(event.newPrice())
                    .divide(event.oldPrice(), 4, RoundingMode.HALF_UP)
                    .doubleValue() * 100;
                existing.setDiscount(Math.max(0, discount));
            }

            existing.setLastUpdated(event.timestamp());
            esOperations.save(existing);
        }
    }

    private void handleStockUpdated(String payload) {
        StockUpdatedEvent event = objectMapper.readValue(
            payload, StockUpdatedEvent.class);

        ProductReadModel existing = esOperations.get(
            event.productId(), ProductReadModel.class);

        if (existing != null) {
            existing.setStockQuantity(event.newQuantity());
            existing.setInStock(event.newQuantity() > 0);
            existing.setLastUpdated(event.timestamp());
            esOperations.save(existing);
        }
    }
}
```

---

## Eventual Consistency

```
The read model is EVENTUALLY consistent with the write model:

Timeline:
  T0: Client sends CreateProduct command
  T1: Write DB updated (immediate)
  T2: Event published to Kafka (~10ms)
  T3: Projection consumer processes event (~50ms)
  T4: Read model updated in Elasticsearch (~100ms)

  Between T1 and T4, the write model and read model are INCONSISTENT.
  This window is typically 50-200ms.

Handling Stale Reads:
  1. Accept eventual consistency (most use cases)
  2. Read-your-writes: After a write, query the write model
     for that specific resource until the read model catches up
  3. Version checking: Return version with both write and read;
     client retries if read version < write version
```

### Read-Your-Writes Pattern

```java
@RestController
@RequestMapping("/api/products")
@RequiredArgsConstructor
public class ProductController {

    private final ProductCommandService commandService;
    private final ProductReadModelRepository readModelRepo;
    private final ProductRepository writeModelRepo;

    @PostMapping
    public ResponseEntity<ProductReadModel> createProduct(
            @RequestBody CreateProductCommand cmd) {
        String productId = commandService.createProduct(cmd);

        // Read-your-writes: return from write model immediately
        // (read model hasn't caught up yet)
        Product product = writeModelRepo.findById(productId).orElseThrow();
        return ResponseEntity.status(HttpStatus.CREATED)
            .body(toReadModel(product));
    }

    @GetMapping("/{id}")
    public ResponseEntity<ProductReadModel> getProduct(
            @PathVariable String id) {
        // Normal reads go to optimized read model
        return readModelRepo.findById(id)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }
}
```

---

## Multiple Read Models

```
One event stream, multiple optimized views:

product.events topic in Kafka
         │
         ├──► [Projection 1] ──► Elasticsearch (full-text search)
         │
         ├──► [Projection 2] ──► Redis (product cache for homepage)
         │
         ├──► [Projection 3] ──► PostgreSQL (reporting/analytics)
         │
         └──► [Projection 4] ──► MongoDB (product catalog API)

Each projection is a separate consumer group.
Each builds a different read model optimized for its use case.
```

---

## Rebuilding Read Models

```
One of CQRS's biggest advantages: read models are DISPOSABLE.

If the read model gets corrupted, out of sync, or you need to
add a new field:

1. Drop the read model (DELETE INDEX products)
2. Reset the consumer group offset to the beginning
3. Replay all events from Kafka
4. Read model is rebuilt from scratch

This is possible because:
  - Kafka retains events (configure retention = infinite)
  - Projections are idempotent (same event → same result)
  - Read models are derived (not the source of truth)
```

### Rebuild Script

```java
@Component
@RequiredArgsConstructor
public class ReadModelRebuilder {

    private final AdminClient kafkaAdmin;
    private final ElasticsearchOperations esOperations;

    public void rebuild(String consumerGroup, String indexName) {
        // Step 1: Delete the read model
        esOperations.indexOps(IndexCoordinates.of(indexName)).delete();
        esOperations.indexOps(IndexCoordinates.of(indexName)).create();

        // Step 2: Reset consumer offset to beginning
        kafkaAdmin.deleteConsumerGroups(List.of(consumerGroup));

        // Step 3: Consumer will automatically start from beginning
        // when group is recreated (auto.offset.reset=earliest)

        log.info("Read model rebuild initiated. Index: {}, Group: {}",
            indexName, consumerGroup);
    }
}
```

---

## Performance Considerations

| Aspect | Command Side | Query Side |
|--------|-------------|------------|
| Optimization | Write throughput, consistency | Read throughput, latency |
| Database | Normalized (PostgreSQL) | Denormalized (Elasticsearch, Redis) |
| Scaling | Scale writes (few instances) | Scale reads (many replicas) |
| Caching | Not needed | Aggressive caching |
| Indexing | Minimal (write speed) | Heavy indexing (read speed) |

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Querying the write model for reads | Defeats CQRS purpose | Strict separation of read/write APIs |
| Not handling projection failures | Stale read model | DLT + monitoring + rebuild capability |
| Synchronous read model updates | Coupling, latency | Asynchronous via Kafka |
| No event versioning | Can't rebuild after schema changes | Version events from day one |
| Overcomplicating simple CRUD | Unnecessary complexity | Use CQRS only when read/write models differ |
| Not monitoring projection lag | Users see stale data | Alert on consumer lag |

---

## Best Practices

1. **Strict separation** — command and query APIs should have no dependencies.
2. **Make projections idempotent** — same event processed twice = same result.
3. **Monitor projection lag** — alert when read model falls behind.
4. **Design read models for queries** — denormalize aggressively, precompute values.
5. **Make read models rebuildable** — you should be able to drop and reconstruct.
6. **Accept eventual consistency** — educate the team and design UI accordingly.
7. **Version your events** — essential for evolving projections over time.
8. **Test projection logic** — unit test each event handler independently.

---

## Interview Questions

### Q1: When is CQRS overkill?

**Answer**: CQRS is overkill when:
- Read and write models are identical (simple CRUD)
- Low traffic that doesn't need separate scaling
- Team is small and the added complexity isn't justified
- The domain is simple with no complex queries
- You don't need multiple read model representations

### Q2: How do you handle the eventual consistency gap in the UI?

**Answer**: Strategies:
1. **Optimistic UI**: Update the UI immediately after the command, before the read model catches up. If the command fails, rollback the UI.
2. **Loading states**: Show "processing" for recently changed data.
3. **Read-your-writes**: After a write, read from the write model for that specific resource.
4. **Polling/WebSocket**: After a command, poll the read model until it reflects the change.
5. **Version headers**: Return a version with writes; client waits until read model has that version.

### Q3: Can you use CQRS without Event Sourcing?

**Answer**: Yes. CQRS simply means separate read and write models. You can use traditional CRUD on the write side (INSERT/UPDATE) and publish change events to Kafka to update the read side. Event Sourcing stores state as events, which naturally feeds the read model, but it's not required. CQRS without Event Sourcing is simpler and still provides most benefits (separate scaling, optimized reads).

### Q4: How would you handle a read model that requires data from multiple aggregates?

**Answer**: This is a common scenario. The projection consumer subscribes to multiple topics. For example, a "Product Detail" read model might need data from `product.events`, `review.events`, and `inventory.events`. The projection consumer handles events from all three topics and enriches the single read model document. This is one of CQRS's strengths: the read model can denormalize data from multiple sources.

---

*Next: [07-strangler-pattern.md](./07-strangler-pattern.md) - Migrating Legacy Systems*

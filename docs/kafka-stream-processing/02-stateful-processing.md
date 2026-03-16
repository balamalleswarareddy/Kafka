# Kafka Streams Stateful Processing

## Table of Contents
1. [Introduction](#introduction)
2. [State Stores](#state-stores)
3. [KTable and GlobalKTable](#ktable-and-globalktable)
4. [Aggregations](#aggregations)
5. [Joins](#joins)
6. [Windowed Operations](#windowed-operations)
7. [State Store Types](#state-store-types)
8. [Changelog Topics](#changelog-topics)
9. [Interactive Queries](#interactive-queries)
10. [Spring Boot with Kafka Streams](#spring-boot)
11. [Common Mistakes](#common-mistakes)
12. [Interview Questions](#interview-questions)

---

## Introduction

Stateful processing is where Kafka Streams shines. It allows you to maintain state (counts, aggregations, joins) across messages while ensuring fault tolerance through changelog topics.

---

## State Stores

```
State Store Architecture:
┌──────────────────────────────────────────────────────────┐
│                  Kafka Streams App                         │
│                                                           │
│  Input Topic ──► Processor ──► State Store ──► Output     │
│                      │              │                      │
│                      │              ▼                      │
│                      │     ┌─────────────────┐            │
│                      │     │  RocksDB (local) │            │
│                      │     │  Key-Value Store  │            │
│                      │     └────────┬────────┘            │
│                      │              │                      │
│                      │              ▼                      │
│                      │     ┌─────────────────┐            │
│                      │     │  Changelog Topic │            │
│                      │     │  (backup/restore)│            │
│                      │     └─────────────────┘            │
└──────────────────────────────────────────────────────────┘

State stores are:
- Local: Stored on disk (RocksDB) for fast access
- Fault-tolerant: Backed by compacted changelog topic
- Partitioned: Each task has its own state store partition
- Recoverable: Rebuilt from changelog on failure
```

---

## KTable and GlobalKTable

```java
// KTable: Partitioned table from compacted topic
StreamsBuilder builder = new StreamsBuilder();

// KTable - each instance sees only its assigned partitions
KTable<String, UserProfile> userProfiles = builder.table(
    "user-profiles",
    Materialized.<String, UserProfile, KeyValueStore<Bytes, byte[]>>
        as("user-profile-store")
        .withKeySerde(Serdes.String())
        .withValueSerde(userProfileSerde));

// GlobalKTable - each instance sees ALL data (broadcast)
GlobalKTable<String, Country> countries = builder.globalTable(
    "countries",
    Materialized.<String, Country, KeyValueStore<Bytes, byte[]>>
        as("country-store"));

// KTable vs GlobalKTable:
// KTable: Partitioned (scalable, used for same-key joins)
// GlobalKTable: Replicated (small datasets, used for enrichment)
```

---

## Aggregations

```java
// Count orders per customer
KStream<String, Order> orders = builder.stream("orders");

KTable<String, Long> orderCounts = orders
    .groupBy((key, order) -> order.getCustomerId())
    .count(Materialized.as("order-counts"));

// Sum order amounts per customer
KTable<String, Double> orderTotals = orders
    .groupBy((key, order) -> order.getCustomerId())
    .aggregate(
        () -> 0.0,  // Initializer
        (customerId, order, total) -> total + order.getAmount(),  // Aggregator
        Materialized.<String, Double, KeyValueStore<Bytes, byte[]>>
            as("order-totals")
            .withValueSerde(Serdes.Double()));

// Reduce (find max order per customer)
KTable<String, Order> maxOrders = orders
    .groupBy((key, order) -> order.getCustomerId())
    .reduce(
        (order1, order2) -> order1.getAmount() > order2.getAmount() ? order1 : order2,
        Materialized.as("max-orders"));
```

---

## Joins

```java
// Stream-Table Join (enrichment)
KStream<String, Order> orders = builder.stream("orders");
KTable<String, Customer> customers = builder.table("customers");

KStream<String, EnrichedOrder> enrichedOrders = orders.join(
    customers,
    (order, customer) -> new EnrichedOrder(order, customer));
// Key must match! Both keyed by customerId

// Stream-Stream Join (correlation within time window)
KStream<String, Order> orders = builder.stream("orders");
KStream<String, Payment> payments = builder.stream("payments");

KStream<String, OrderPayment> matched = orders.join(
    payments,
    (order, payment) -> new OrderPayment(order, payment),
    JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)));
// Joins order with payment if they share the same key
// within a 5-minute window

// Table-Table Join
KTable<String, UserProfile> profiles = builder.table("profiles");
KTable<String, UserPreferences> prefs = builder.table("preferences");

KTable<String, FullUser> fullUsers = profiles.join(
    prefs,
    (profile, preferences) -> new FullUser(profile, preferences));
```

---

## Windowed Operations

```java
// Tumbling Window: Fixed, non-overlapping windows
KTable<Windowed<String>, Long> hourlyOrderCounts = orders
    .groupBy((key, order) -> order.getCustomerId())
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1)))
    .count(Materialized.as("hourly-counts"));

// Hopping Window: Overlapping windows
KTable<Windowed<String>, Long> slidingCounts = orders
    .groupBy((key, order) -> order.getCustomerId())
    .windowedBy(TimeWindows
        .ofSizeWithNoGrace(Duration.ofMinutes(5))
        .advanceBy(Duration.ofMinutes(1)))
    .count();
// 5-min window, advancing every 1 min
// Each event in 5 windows

// Session Window: Gap-based windows
KTable<Windowed<String>, Long> sessionCounts = orders
    .groupBy((key, order) -> order.getCustomerId())
    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(30)))
    .count();
// Windows close after 30 minutes of inactivity
```

---

## Changelog Topics

```
Changelog Topics:
  Auto-created for every state store
  Topic name: {application.id}-{store-name}-changelog
  
  Example: order-service-order-counts-changelog
  
  Properties:
  - Compacted (only latest value per key retained)
  - Replicated (fault-tolerant)
  - Used to rebuild state stores on failure

  Recovery Process:
  1. Streams app starts / task reassigned
  2. State store is empty (new instance)
  3. Read changelog topic from beginning
  4. Replay all records to rebuild state
  5. Once caught up, start processing new records
```

---

## Interactive Queries

```java
// Query state stores from outside the topology
@RestController
public class OrderStatsController {

    @Autowired
    private StreamsBuilderFactoryBean streamsFactory;

    @GetMapping("/api/stats/orders/{customerId}")
    public ResponseEntity<Long> getOrderCount(@PathVariable String customerId) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        
        ReadOnlyKeyValueStore<String, Long> store = streams.store(
            StoreQueryParameters.fromNameAndType(
                "order-counts", QueryableStoreTypes.keyValueStore()));
        
        Long count = store.get(customerId);
        return count != null 
            ? ResponseEntity.ok(count) 
            : ResponseEntity.notFound().build();
    }

    @GetMapping("/api/stats/orders/all")
    public Map<String, Long> getAllOrderCounts() {
        ReadOnlyKeyValueStore<String, Long> store = getStore("order-counts");
        
        Map<String, Long> result = new HashMap<>();
        try (KeyValueIterator<String, Long> iterator = store.all()) {
            iterator.forEachRemaining(kv -> result.put(kv.key, kv.value));
        }
        return result;
    }
}
```

---

## Spring Boot with Kafka Streams

```java
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreamsConfiguration streamsConfig() {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-analytics");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams");
        return new KafkaStreamsConfiguration(props);
    }

    @Bean
    public KStream<String, Order> orderStream(StreamsBuilder builder) {
        KStream<String, Order> orders = builder.stream("orders",
            Consumed.with(Serdes.String(), orderSerde()));
        
        // Count per customer
        orders.groupBy((key, order) -> order.getCustomerId(),
                Grouped.with(Serdes.String(), orderSerde()))
            .count(Materialized.as("customer-order-counts"))
            .toStream()
            .to("customer-stats", Produced.with(Serdes.String(), Serdes.Long()));
        
        return orders;
    }
}
```

---

## Common Mistakes

### Mistake 1: GlobalKTable for Large Datasets

```java
// BAD: GlobalKTable with millions of records
GlobalKTable<String, Transaction> allTransactions = 
    builder.globalTable("transactions");
// Replicates ALL data to EVERY instance → OOM!

// GOOD: Use KTable (partitioned) for large datasets
KTable<String, Transaction> transactions = builder.table("transactions");
```

### Mistake 2: Not Configuring State Store Location

```java
// BAD: Default /tmp location (lost on restart)
// No state.dir configured

// GOOD: Persistent storage location
props.put(StreamsConfig.STATE_DIR_CONFIG, "/data/kafka-streams");
```

---

## Interview Questions

### Q1: How does Kafka Streams maintain state across failures?

**Answer:**
Every state store is backed by a compacted changelog topic. When state is modified, the change is also written to the changelog. If a Streams instance fails, the task is reassigned to another instance which rebuilds the state store by replaying the changelog from the beginning. Standby replicas (`num.standby.replicas`) can pre-warm state stores on other instances, reducing recovery time.

### Q2: Explain the difference between KTable and GlobalKTable.

**Answer:**
**KTable** is partitioned — each Streams instance only holds data for its assigned partitions (scalable, used for same-key joins). **GlobalKTable** is replicated — every instance holds a complete copy of the data (used for small reference data, enables foreign-key enrichment). Use GlobalKTable for small, slowly-changing lookup data (countries, configs). Use KTable for large, frequently-updated data.

### Q3: How do windowed aggregations work in Kafka Streams?

**Answer:**
Windowed aggregations group events by key and time window. **Tumbling windows** are fixed, non-overlapping (e.g., hourly counts). **Hopping windows** overlap (e.g., 5-min window every 1 min). **Session windows** are gap-based, closing after inactivity. Results are stored in windowed state stores keyed by `Windowed<K>`. Late-arriving events update the window if within the grace period. Results are emitted as the window advances.

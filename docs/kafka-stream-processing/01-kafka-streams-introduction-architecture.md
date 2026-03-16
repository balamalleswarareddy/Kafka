# Kafka Streams - Complete Introduction and Architecture

## Table of Contents
1. [What is Kafka Streams?](#what-is-kafka-streams)
2. [Why Kafka Streams Exists](#why-kafka-streams-exists)
3. [Kafka Streams Architecture](#kafka-streams-architecture)
4. [Core Concepts](#core-concepts)
5. [Stateless vs Stateful Processing](#stateless-vs-stateful-processing)
6. [Kafka Streams vs Other Solutions](#kafka-streams-vs-other-solutions)
7. [Real-World Use Cases](#real-world-use-cases)
8. [Getting Started](#getting-started)
9. [Interview Questions](#interview-questions)

---

## What is Kafka Streams?

### Definition

**Kafka Streams** is a client library for building real-time streaming applications and microservices where the input and output data are stored in Kafka clusters.

### Key Characteristics

```
┌─────────────────────────────────────────────────────────────┐
│                   KAFKA STREAMS                              │
│                                                              │
│  ✓ Java Library (not a framework)                          │
│  ✓ No external dependencies (just Kafka)                   │
│  ✓ Exactly-once processing semantics                       │
│  ✓ Stateful and stateless processing                       │
│  ✓ Windowing support (tumbling, hopping, sliding)          │
│  ✓ Built-in fault tolerance                                │
│  ✓ Elastic scaling (add instances dynamically)             │
│  ✓ Interactive queries (query application state)           │
└─────────────────────────────────────────────────────────────┘
```

### Analogy

Think of Kafka Streams as:
- **A conveyor belt processor** - Data continuously flows through, gets transformed
- **A real-time calculator** - Computes results as data arrives
- **A living spreadsheet** - Constantly updates as new data comes in

---

## Why Kafka Streams Exists

### The Problem

**Traditional Batch Processing**:
```
Source Data → Wait (hours/days) → Batch Job → Results

Example:
Sales data collected all day
    ↓
Wait until midnight
    ↓
Run batch aggregation
    ↓
Generate reports at 1 AM

Problem: Insights are 12-24 hours old! ❌
```

**Traditional Stream Processing (Spark, Flink)**:
```
Requires:
- Separate cluster (Spark/Flink cluster)
- Resource management (YARN/Mesos/K8s)
- Complex setup and maintenance
- Operational overhead ⚠️
```

### The Solution: Kafka Streams

```
Source Data → Kafka → Kafka Streams App → Results

Benefits:
✓ Real-time processing (milliseconds)
✓ No separate cluster needed
✓ Simple Java application
✓ Scales by adding instances
✓ Built-in fault tolerance
✓ Exactly-once semantics
```

**Example**:
```
Sales transaction arrives
    ↓ (milliseconds)
Kafka Streams processes
    ↓ (milliseconds)
Dashboard updated
    
Result: Real-time insights! ✅
```

---

## Kafka Streams Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA CLUSTER                             │
│                                                              │
│  Input Topic: orders                                        │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                 │
│  │ Part 0   │  │ Part 1   │  │ Part 2   │                 │
│  └──────────┘  └──────────┘  └──────────┘                 │
│       │              │              │                        │
└───────┼──────────────┼──────────────┼────────────────────────┘
        │              │              │
        ▼              ▼              ▼
┌─────────────────────────────────────────────────────────────┐
│              KAFKA STREAMS APPLICATION                       │
│                                                              │
│  ┌────────────────┐        ┌────────────────┐             │
│  │   Instance 1   │        │   Instance 2   │             │
│  │                │        │                │             │
│  │  Processes:    │        │  Processes:    │             │
│  │  Partition 0   │        │  Partition 1   │             │
│  │                │        │  Partition 2   │             │
│  │  State Store   │        │  State Store   │             │
│  │  (RocksDB)     │        │  (RocksDB)     │             │
│  └────────────────┘        └────────────────┘             │
└─────────────────────────────────────────────────────────────┘
        │              │              │
        ▼              ▼              ▼
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA CLUSTER                             │
│                                                              │
│  Output Topic: order-totals                                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                 │
│  │ Part 0   │  │ Part 1   │  │ Part 2   │                 │
│  └──────────┘  └──────────┘  └──────────┘                 │
└─────────────────────────────────────────────────────────────┘
```

### Kafka Streams Application Structure

```
┌─────────────────────────────────────────────────────────────┐
│             KAFKA STREAMS APPLICATION                        │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Stream Thread 1                                      │  │
│  │                                                       │  │
│  │  ┌─────────────┐    ┌─────────────┐                │  │
│  │  │   Task 1    │    │   Task 2    │                │  │
│  │  │             │    │             │                │  │
│  │  │ Partition 0 │    │ Partition 1 │                │  │
│  │  │ State Store │    │ State Store │                │  │
│  │  └─────────────┘    └─────────────┘                │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Stream Thread 2                                      │  │
│  │                                                       │  │
│  │  ┌─────────────┐                                     │  │
│  │  │   Task 3    │                                     │  │
│  │  │             │                                     │  │
│  │  │ Partition 2 │                                     │  │
│  │  │ State Store │                                     │  │
│  │  └─────────────┘                                     │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘

Each Task:
- Processes one or more partitions
- Maintains its own state store
- Runs in a stream thread
```

### Key Components

#### 1. **Stream Threads**

```java
// Configure number of threads
Properties props = new Properties();
props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 4);

// Each thread processes multiple tasks
// More threads = more parallelism (within single instance)
```

#### 2. **Tasks**

```
Task = Smallest unit of work in Kafka Streams

One task per partition combination:
- Input partition(s)
- Processing logic
- Output partition(s)
- State store (if stateful)

Tasks distributed across threads and instances
```

#### 3. **State Stores**

```
Local database (RocksDB by default):
- Stores intermediate state
- Enables stateful operations (aggregations, joins)
- Backed by changelog topic (fault tolerance)
- Queryable via Interactive Queries

┌─────────────────────────────────┐
│       State Store (RocksDB)     │
│                                 │
│  Key: "user123"                 │
│  Value: {                       │
│    "clickCount": 42,            │
│    "totalSpent": 999.99         │
│  }                              │
└─────────────────────────────────┘
         ↕ (bidirectional sync)
┌─────────────────────────────────┐
│   Changelog Topic (Kafka)       │
│   app-state-changelog-0         │
└─────────────────────────────────┘
```

---

## Core Concepts

### KStream vs KTable vs GlobalKTable

```
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA STREAMS ABSTRACTIONS                │
│                                                              │
│  KStream      │  Stream of records (events)                 │
│               │  Each record is independent                  │
│               │  Inserts only                                │
│                                                              │
│  KTable       │  Changelog stream (updates)                 │
│               │  Latest value per key                        │
│               │  Upserts (insert/update)                     │
│                                                              │
│  GlobalKTable │  Replicated KTable                          │
│               │  All partitions on every instance           │
│               │  Used for reference data                     │
└─────────────────────────────────────────────────────────────┘
```

### KStream Example

```java
// Stream of individual click events
KStream<String, ClickEvent> clicks = 
    builder.stream("user-clicks");

// Each record is a separate event
Record 1: user123 clicked product A
Record 2: user123 clicked product B
Record 3: user456 clicked product C
Record 4: user123 clicked product A again

[All records retained, treated independently]
```

### KTable Example

```java
// Table of user profiles (latest state per user)
KTable<String, UserProfile> profiles = 
    builder.table("user-profiles");

// Only latest value per key matters
Record 1: user123 → {name: "Alice", age: 25}
Record 2: user456 → {name: "Bob", age: 30}
Record 3: user123 → {name: "Alice", age: 26}  [UPDATE]

Current State:
user123 → {name: "Alice", age: 26}  [Latest value]
user456 → {name: "Bob", age: 30}

[Earlier value for user123 discarded]
```

### GlobalKTable Example

```java
// Product catalog (reference data)
GlobalKTable<String, Product> products = 
    builder.globalTable("products");

// Replicated to ALL instances
Instance 1: Has complete product catalog
Instance 2: Has complete product catalog
Instance 3: Has complete product catalog

// Enables local lookups without network calls
```

---

## Stateless vs Stateful Processing

### Stateless Operations

**No memory of previous records**

```java
// Filter (stateless)
KStream<String, Order> orders = builder.stream("orders");
KStream<String, Order> bigOrders = orders
    .filter((key, order) -> order.getAmount() > 1000);

// Map (stateless)
KStream<String, String> customerIds = orders
    .map((key, order) -> 
        KeyValue.pair(order.getCustomerId(), order.getId())
    );

// FlatMap (stateless)
KStream<String, String> items = orders
    .flatMapValues(order -> order.getItems());

[Each record processed independently]
[No state maintained between records]
```

### Stateful Operations

**Maintains state across records**

```java
// Count (stateful)
KTable<String, Long> orderCountsByCustomer = orders
    .groupByKey()
    .count(Materialized.as("customer-order-counts"));

// Aggregate (stateful)
KTable<String, Double> revenueByCustomer = orders
    .groupByKey()
    .aggregate(
        () -> 0.0,  // Initializer
        (key, order, total) -> total + order.getAmount(),  // Aggregator
        Materialized.as("customer-revenue")
    );

[State maintained in local store]
[Previous records affect current result]
```

### State Store Visualization

```
Processing orders for customer "CUST-123":

Order 1: $100
State Store: {"CUST-123": $100}

Order 2: $250
State Store: {"CUST-123": $350}  [Updated]

Order 3: $50
State Store: {"CUST-123": $400}  [Updated]

[State persisted and updated with each order]
```

---

## Kafka Streams vs Other Solutions

### Comparison Table

| Feature | Kafka Streams | Apache Spark | Apache Flink | Traditional Consumer |
|---------|--------------|--------------|--------------|---------------------|
| **Deployment** | Simple app | Cluster required | Cluster required | Simple app |
| **Latency** | Milliseconds | Seconds | Milliseconds | Milliseconds |
| **Exactly-Once** | Yes | Yes | Yes | Manual |
| **Stateful Processing** | Yes | Yes | Yes | Manual |
| **Windowing** | Built-in | Built-in | Built-in | Manual |
| **Learning Curve** | Low | High | High | Low |
| **Ops Complexity** | Low | High | High | Low |
| **Scaling** | Add instances | Manage cluster | Manage cluster | Add instances |

### When to Use Each

**Use Kafka Streams When**:
```
✓ Input/output is in Kafka
✓ Need millisecond latency
✓ Want simple deployment (just a Java app)
✓ Don't want to manage a cluster
✓ Need exactly-once semantics
✓ Team knows Java
```

**Use Spark Streaming When**:
```
✓ Batch and streaming in same codebase
✓ Need ML integration
✓ Complex analytics across multiple sources
✓ Already have Spark cluster
✓ Team knows Scala/Python
```

**Use Flink When**:
```
✓ Need true streaming (not micro-batch)
✓ Ultra-low latency requirements
✓ Complex event processing
✓ Already have Flink cluster
```

**Use Traditional Consumer When**:
```
✓ Simple transformations only
✓ No aggregations or joins needed
✓ Maximum control required
✓ Non-Kafka output destination
```

---

## Real-World Use Cases

### 1. Real-Time Analytics

```java
// Calculate orders per minute in real-time
KStream<String, Order> orders = builder.stream("orders");

KTable<Windowed<String>, Long> ordersPerMinute = orders
    .groupByKey()
    .windowedBy(TimeWindows.of(Duration.ofMinutes(1)))
    .count();

// Query current minute's order count via REST API
// Update dashboards in real-time
```

**Companies**: LinkedIn (activity metrics), Uber (trip analytics)

### 2. Fraud Detection

```java
// Detect suspicious transactions in real-time
KStream<String, Transaction> transactions = 
    builder.stream("transactions");

KStream<String, Alert> fraudAlerts = transactions
    .groupByKey()
    .windowedBy(SessionWindows.with(Duration.ofMinutes(5)))
    .aggregate(
        TransactionAggregator::new,
        (key, txn, agg) -> agg.add(txn),
        Materialized.as("transaction-sessions")
    )
    .filter((key, agg) -> agg.isSuspicious())
    .mapValues(agg -> new Alert("Fraud detected", agg));

fraudAlerts.to("fraud-alerts");
```

**Companies**: Financial institutions, payment processors

### 3. User Session Tracking

```java
// Track user sessions with session windows
KStream<String, ClickEvent> clicks = builder.stream("user-clicks");

KTable<Windowed<String>, UserSession> sessions = clicks
    .groupByKey()
    .windowedBy(SessionWindows.with(Duration.ofMinutes(30))
        .grace(Duration.ofMinutes(5)))
    .aggregate(
        UserSession::new,
        (key, click, session) -> session.addClick(click),
        (key, sess1, sess2) -> sess1.merge(sess2),
        Materialized.as("user-sessions")
    );
```

**Companies**: Web analytics platforms, e-commerce sites

### 4. Inventory Management

```java
// Real-time inventory tracking
KStream<String, OrderEvent> orders = builder.stream("orders");
KTable<String, Product> inventory = builder.table("inventory");

// Join orders with inventory
KStream<String, StockUpdate> stockUpdates = orders
    .join(inventory,
        (order, product) -> new StockUpdate(
            product.getId(),
            product.getStock() - order.getQuantity()
        ),
        Joined.with(Serdes.String(), orderSerde, productSerde)
    );

stockUpdates.to("inventory-updates");
```

**Companies**: E-commerce platforms, retail chains

### 5. Stream Enrichment

```java
// Enrich orders with customer and product data
KStream<String, Order> orders = builder.stream("orders");
GlobalKTable<String, Customer> customers = 
    builder.globalTable("customers");
GlobalKTable<String, Product> products = 
    builder.globalTable("products");

KStream<String, EnrichedOrder> enrichedOrders = orders
    .join(customers,
        (orderId, order) -> order.getCustomerId(),
        (order, customer) -> order.withCustomer(customer))
    .join(products,
        (orderId, order) -> order.getProductId(),
        (order, product) -> order.withProduct(product));
```

**Companies**: Data platforms, analytics providers

---

## Getting Started

### Maven Dependency

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-streams</artifactId>
    <version>3.6.1</version>
</dependency>
```

### Basic Example

```java
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;

public class SimpleKafkaStreamsApp {
    
    public static void main(String[] args) {
        // Configuration
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "simple-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, 
            Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, 
            Serdes.String().getClass());
        
        // Topology
        StreamsBuilder builder = new StreamsBuilder();
        
        // Read from input topic
        KStream<String, String> input = builder.stream("input-topic");
        
        // Transform (uppercase values)
        KStream<String, String> transformed = input
            .mapValues(value -> value.toUpperCase());
        
        // Write to output topic
        transformed.to("output-topic");
        
        // Start the application
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();
        
        // Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
```

---

## Summary

### Key Takeaways

1. **Kafka Streams** is a client library for real-time stream processing, no separate cluster needed

2. **Three main abstractions**: KStream (event stream), KTable (changelog), GlobalKTable (replicated reference data)

3. **Stateless operations**: filter, map, flatMap (no memory between records)

4. **Stateful operations**: aggregations, joins, windowing (maintains state in RocksDB)

5. **Exactly-once semantics** built-in for reliable processing

6. **Elastic scaling** by simply adding more application instances

7. **Interactive Queries** allow querying application state via REST APIs

---

## Interview Questions

**Q: What is Kafka Streams and how does it differ from Spark Streaming?**

**A**: Kafka Streams is a client library for building streaming applications, deployed as simple Java applications without requiring a separate cluster. Spark Streaming requires a Spark cluster (resource manager, workers, etc.). Kafka Streams offers: (1) simpler deployment (just run the app), (2) lower latency (true streaming vs micro-batch), (3) no operational overhead, (4) tight Kafka integration. Use Kafka Streams when input/output is Kafka and you want simplicity. Use Spark when you need ML integration or batch+streaming in one codebase.

**Q: Explain the difference between KStream and KTable.**

**A**: 
**KStream** represents a stream of individual records (events). Each record is independent. Example: click events - every click is a separate event, all retained.

**KTable** represents a changelog stream where each record is an update to a key's value. Only latest value per key matters. Example: user profiles - updating user123's age replaces previous value.

Analogy: KStream = transaction log, KTable = database table (current state).

**Q: How does Kafka Streams achieve fault tolerance?**

**A**: Fault tolerance through:
1. **State store replication**: Every state change written to changelog topic in Kafka (replicated)
2. **Task reassignment**: If instance fails, its tasks reassigned to other instances
3. **State restoration**: New instance reads changelog topic to rebuild state
4. **Exactly-once semantics**: Transactions ensure atomic writes to state stores and output topics

Example: Instance 1 crashes processing partition 0. Instance 2 takes over, reads changelog to restore state, resumes from last checkpoint. No data loss.

**Q: What are windowing operations and when would you use them?**

**A**: Windowing groups records into time-based buckets for aggregations. Types:
- **Tumbling**: Fixed, non-overlapping (e.g., orders per hour)
- **Hopping**: Fixed, overlapping (e.g., rolling 5-minute averages)
- **Sliding**: Variable-size based on record timestamps
- **Session**: Based on inactivity gaps (e.g., user sessions)

Use cases: real-time dashboards (orders per minute), fraud detection (transactions per 5 minutes), session tracking (user activity periods).

---

**Continue to**: [Kafka Streams Part 2 - Advanced Operations](./02-kafka-streams-advanced.md)

---

**© 2025 Kafka Deep Learning Knowledge Base**

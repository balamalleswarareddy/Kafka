# Kafka Streams Joins Explained

## Table of Contents
1. [Join Types Overview](#join-types)
2. [KStream-KStream Join](#stream-stream)
3. [KStream-KTable Join](#stream-table)
4. [KStream-GlobalKTable Join](#stream-globaltable)
5. [KTable-KTable Join](#table-table)
6. [Join Requirements and Co-Partitioning](#co-partitioning)
7. [Foreign-Key Joins](#foreign-key-joins)
8. [Spring Boot Join Examples](#spring-boot)
9. [Interview Questions](#interview-questions)

---

## Join Types Overview

```
Join Type Matrix:
┌────────────────────┬───────────┬───────────┬────────────┐
│ Join               │ Inner     │ Left      │ Outer      │
│───────────────────│──────────│──────────│───────────│
│ KStream-KStream    │ ✓         │ ✓         │ ✓          │
│ KStream-KTable     │ ✓         │ ✓         │ ✗          │
│ KStream-GlobalKT   │ ✓         │ ✓         │ ✗          │
│ KTable-KTable      │ ✓         │ ✓         │ ✓          │
└────────────────────┴───────────┴───────────┴────────────┘

Requirements:
- KStream-KStream: Windowed (time-bounded), co-partitioned
- KStream-KTable: Co-partitioned (same partition count + key)
- KStream-GlobalKTable: No co-partitioning needed (broadcast)
- KTable-KTable: Co-partitioned
```

---

## KStream-KStream Join

```java
// Correlate orders with payments within 5 minutes
KStream<String, Order> orders = builder.stream("orders");
KStream<String, Payment> payments = builder.stream("payments");

// Inner join
KStream<String, OrderPayment> matched = orders.join(
    payments,
    (order, payment) -> new OrderPayment(order, payment),
    JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)),
    StreamJoined.with(Serdes.String(), orderSerde, paymentSerde));

// Left join (order without matching payment)
KStream<String, OrderPayment> withOptionalPayment = orders.leftJoin(
    payments,
    (order, payment) -> new OrderPayment(order, payment),
    JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)));
```

---

## KStream-KTable Join

```java
// Enrich orders with customer data
KStream<String, Order> orders = builder.stream("orders");
KTable<String, Customer> customers = builder.table("customers");

// Must be co-partitioned (same key = customerId)
KStream<String, EnrichedOrder> enriched = orders.join(
    customers,
    (order, customer) -> new EnrichedOrder(order, customer));

// Left join (order even without customer data)
KStream<String, EnrichedOrder> enrichedLeft = orders.leftJoin(
    customers,
    (order, customer) -> new EnrichedOrder(order, 
        customer != null ? customer : Customer.unknown()));
```

---

## KStream-GlobalKTable Join

```java
// Enrich with reference data (no co-partitioning needed)
KStream<String, Order> orders = builder.stream("orders");
GlobalKTable<String, Country> countries = builder.globalTable("countries");

KStream<String, EnrichedOrder> withCountry = orders.join(
    countries,
    (orderKey, order) -> order.getCountryCode(),  // Key mapper
    (order, country) -> new EnrichedOrder(order, country));
// The key mapper extracts the join key from the stream record
// No co-partitioning needed - GlobalKTable is fully replicated
```

---

## Join Requirements and Co-Partitioning

```
Co-Partitioning Requirements:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  For KStream-KTable and KStream-KStream joins:            │
│  1. Same number of partitions                             │
│  2. Same partitioning strategy (same key type)            │
│  3. Records with same key in same partition number         │
│                                                           │
│  If NOT co-partitioned:                                   │
│  Use selectKey() + through() to repartition               │
│                                                           │
│  orders.selectKey((key, order) -> order.getCustomerId())  │
│        .through("orders-rekeyed")  // Repartition topic   │
│        .join(customers, ...);                             │
│                                                           │
│  GlobalKTable joins do NOT require co-partitioning         │
│  (data is replicated to all instances)                    │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Foreign-Key Joins

```java
// KTable-KTable foreign-key join (Kafka 2.4+)
KTable<String, Order> orders = builder.table("orders");      // Key: orderId
KTable<String, Customer> customers = builder.table("customers"); // Key: customerId

// Join orders with customers using customerId as foreign key
KTable<String, EnrichedOrder> enriched = orders.join(
    customers,
    order -> order.getCustomerId(),  // Foreign key extractor
    (order, customer) -> new EnrichedOrder(order, customer));
// Key of result: orderId (from the left table)
// No co-partitioning needed for FK joins!
```

---

## Interview Questions

### Q1: What is co-partitioning and why is it required for joins?

**Answer:**
Co-partitioning means two topics have the same number of partitions and use the same partitioning strategy, ensuring records with the same key are in the same partition number in both topics. It's required for KStream-KTable and KStream-KStream joins because Kafka Streams assigns partitions to tasks — a task processing partition N of topic A also processes partition N of topic B. Without co-partitioning, a record in partition 2 of one topic might need to join with a record in partition 5 of another, but they'd be in different tasks.

### Q2: When would you use GlobalKTable over KTable for joins?

**Answer:**
Use GlobalKTable for: (1) Small reference/lookup data (countries, configs); (2) When co-partitioning isn't possible; (3) When the foreign key differs from the stream key. Every instance gets a full copy, so it doesn't scale for large datasets. Use KTable for large datasets where co-partitioning is feasible. GlobalKTable eliminates the need for repartitioning but requires every instance to hold all the data in memory.

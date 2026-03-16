# KSQL and Kafka Streams Comparison

## Table of Contents
1. [KSQL Overview](#ksql-overview)
2. [KSQL vs Kafka Streams](#comparison)
3. [KSQL Queries](#ksql-queries)
4. [When to Use Which](#when-to-use)
5. [Interview Questions](#interview-questions)

---

## KSQL Overview

```
KSQL Architecture:
┌──────────────────────────────────────────────────────────┐
│  KSQL Server (runs Kafka Streams under the hood)          │
│                                                           │
│  SQL Queries ──► Kafka Streams Topology ──► Output Topics │
│                                                           │
│  CREATE STREAM orders_stream (                            │
│    orderId VARCHAR KEY,                                   │
│    customerId VARCHAR,                                    │
│    amount DOUBLE,                                         │
│    status VARCHAR                                         │
│  ) WITH (                                                 │
│    KAFKA_TOPIC='orders',                                  │
│    VALUE_FORMAT='JSON'                                    │
│  );                                                       │
│                                                           │
│  CREATE TABLE customer_order_counts AS                    │
│    SELECT customerId, COUNT(*) as order_count             │
│    FROM orders_stream                                     │
│    GROUP BY customerId;                                   │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## KSQL vs Kafka Streams

```
┌────────────────────┬─────────────────────┬──────────────────┐
│ Aspect             │ KSQL                │ Kafka Streams     │
│───────────────────│────────────────────│─────────────────│
│ Interface          │ SQL                  │ Java/Scala API    │
│ Deployment         │ Separate KSQL Server │ Embedded in app   │
│ Flexibility        │ Limited to SQL       │ Full programming  │
│ Complex logic      │ Limited              │ Unlimited         │
│ External calls     │ UDFs only            │ Any Java code     │
│ Testing            │ Manual/ksql-test     │ TopologyTestDriver│
│ Learning curve     │ Low (SQL)            │ Medium (Java API) │
│ Best for           │ Ad-hoc analytics     │ Production apps   │
│ State management   │ Managed              │ Full control      │
│ CI/CD              │ Script-based         │ Standard Java CI  │
└────────────────────┴─────────────────────┴──────────────────┘
```

---

## KSQL Queries

```sql
-- Stream (unbounded, append-only)
CREATE STREAM orders_stream (
  orderId VARCHAR KEY,
  customerId VARCHAR,
  amount DOUBLE
) WITH (KAFKA_TOPIC='orders', VALUE_FORMAT='JSON');

-- Derived stream (filter)
CREATE STREAM high_value_orders AS
  SELECT * FROM orders_stream WHERE amount > 1000;

-- Table (aggregation)
CREATE TABLE hourly_revenue AS
  SELECT customerId,
    WINDOWSTART AS window_start,
    SUM(amount) AS total_revenue,
    COUNT(*) AS order_count
  FROM orders_stream
  WINDOW TUMBLING (SIZE 1 HOUR)
  GROUP BY customerId;

-- Join
CREATE STREAM enriched_orders AS
  SELECT o.orderId, o.amount, c.name, c.email
  FROM orders_stream o
  JOIN customers_table c ON o.customerId = c.customerId;

-- Push query (real-time subscription)
SELECT * FROM hourly_revenue EMIT CHANGES;

-- Pull query (point lookup)
SELECT * FROM hourly_revenue WHERE customerId = 'cust-123';
```

---

## When to Use Which

```
Use KSQL when:
- Quick analytics on streaming data
- SQL-skilled team
- Ad-hoc exploration
- Simple transformations and aggregations
- Dashboarding and monitoring

Use Kafka Streams when:
- Complex business logic
- External service integration
- Custom serialization
- Fine-grained error handling
- Embedded in microservices
- Full CI/CD pipeline needed
- Performance-critical applications
```

---

## Interview Questions

### Q1: What is the relationship between KSQL and Kafka Streams?

**Answer:**
KSQL runs on top of Kafka Streams. When you write a KSQL query, it's compiled into a Kafka Streams topology that runs on the KSQL server. KSQL provides a SQL interface to Kafka Streams, making it accessible without Java programming. However, it's limited to what SQL can express. Kafka Streams provides the full Java API for complex processing logic that SQL can't handle.

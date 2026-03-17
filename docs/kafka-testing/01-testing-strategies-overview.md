# Kafka Testing Strategies Overview

## Table of Contents
1. [Introduction](#introduction)
2. [The Testing Pyramid for Kafka](#testing-pyramid)
3. [Types of Tests](#types-of-tests)
4. [Testing Challenges](#testing-challenges)
5. [Testing Tools Landscape](#testing-tools)
6. [Test Environment Strategies](#test-environments)
7. [What to Test](#what-to-test)
8. [Test Data Management](#test-data)
9. [CI/CD Integration](#cicd-integration)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Testing Kafka-based systems is fundamentally different from testing synchronous REST APIs. Messages are asynchronous, delivery is eventual, and side effects are distributed across services. This chapter establishes a comprehensive testing strategy for Kafka applications.

---

## The Testing Pyramid for Kafka

```
The Kafka Testing Pyramid:

                    /\
                   /  \
                  / E2E \        End-to-End Tests
                 / Tests \       (Full Kafka cluster, multiple services)
                /──────────\     ~5% of tests, slowest
               /            \
              / Integration   \   Integration Tests
             /   Tests         \  (Embedded Kafka or Testcontainers)
            /───────────────────\ ~25% of tests, medium speed
           /                     \
          /     Unit Tests        \  Unit Tests
         /     (No Kafka needed)   \ (Serialization, handlers, logic)
        /───────────────────────────\ ~70% of tests, fastest
       /                             \

Key Insight: Most Kafka testing should be UNIT tests
that test business logic WITHOUT Kafka infrastructure.
```

---

## Types of Tests

```
┌──────────────────┬───────────────────────────────────────────────┐
│ Test Type        │ What it Tests                                 │
├──────────────────┼───────────────────────────────────────────────┤
│ Unit Test        │ Serialization/deserialization logic            │
│                  │ Message handler business logic                 │
│                  │ Event transformation                           │
│                  │ Partition key generation                       │
│                  │ Error handling logic                           │
├──────────────────┼───────────────────────────────────────────────┤
│ Component Test   │ Producer sends correct messages                │
│ (Embedded Kafka) │ Consumer processes messages correctly          │
│                  │ Kafka listener configuration                   │
│                  │ Error handler behavior                         │
│                  │ Retry and DLT flows                           │
├──────────────────┼───────────────────────────────────────────────┤
│ Integration Test │ End-to-end message flow                        │
│ (Testcontainers) │ Schema Registry interaction                    │
│                  │ Real Kafka + real DB                           │
│                  │ Multi-partition behavior                       │
│                  │ Consumer group rebalancing                     │
├──────────────────┼───────────────────────────────────────────────┤
│ Contract Test    │ Event schema compatibility                     │
│                  │ Producer-consumer contract verification        │
│                  │ Schema evolution safety                        │
├──────────────────┼───────────────────────────────────────────────┤
│ Performance Test │ Throughput under load                          │
│                  │ Latency percentiles                            │
│                  │ Consumer lag behavior                          │
│                  │ Back-pressure handling                         │
├──────────────────┼───────────────────────────────────────────────┤
│ Chaos Test       │ Broker failure recovery                        │
│                  │ Network partition handling                     │
│                  │ Consumer crash and rebalance                   │
│                  │ Data loss verification                         │
└──────────────────┴───────────────────────────────────────────────┘
```

---

## Testing Challenges

```
Why Kafka testing is hard:

1. ASYNCHRONOUS NATURE
   Producer sends → ??? → Consumer receives
   You can't just assert immediately after sending.
   Solution: Use Awaitility or CountDownLatch for assertions.

2. EVENTUAL CONSISTENCY
   After producing, when does the consumer process it?
   Solution: Poll or wait with timeout for expected state.

3. ORDERING IS PER-PARTITION
   Messages may arrive in unexpected order across partitions.
   Solution: Test with single partition, or assert per-key ordering.

4. STATE IS DISTRIBUTED
   Side effects happen in different services.
   Solution: Integration tests with shared test environment.

5. INFRASTRUCTURE DEPENDENCY
   Need Kafka, Schema Registry, Zookeeper/KRaft.
   Solution: Embedded Kafka (fast) or Testcontainers (realistic).

6. CONSUMER OFFSETS ARE PERSISTENT
   Previous test runs may affect current tests.
   Solution: Unique group IDs per test, or reset offsets.
```

---

## Testing Tools Landscape

```
┌───────────────────────────┬──────────────────────────────────────┐
│ Tool                      │ Use Case                             │
├───────────────────────────┼──────────────────────────────────────┤
│ spring-kafka-test         │ @EmbeddedKafka, in-memory broker     │
│ (@EmbeddedKafka)          │ Fast, no external dependencies       │
├───────────────────────────┼──────────────────────────────────────┤
│ Testcontainers            │ Real Kafka in Docker                 │
│ (KafkaContainer)          │ Realistic, supports Schema Registry  │
├───────────────────────────┼──────────────────────────────────────┤
│ Awaitility                │ Async assertion library              │
│                           │ Wait for conditions with timeout     │
├───────────────────────────┼──────────────────────────────────────┤
│ MockSchemaRegistryClient  │ In-memory Schema Registry            │
│                           │ For unit/component tests             │
├───────────────────────────┼──────────────────────────────────────┤
│ TopologyTestDriver        │ Kafka Streams unit testing           │
│                           │ No broker needed                     │
├───────────────────────────┼──────────────────────────────────────┤
│ MockProducer / Consumer   │ Kafka client unit testing            │
│                           │ Verify send/receive behavior         │
├───────────────────────────┼──────────────────────────────────────┤
│ Kafdrop / AKHQ            │ Visual Kafka inspection              │
│                           │ Debug test data in topics            │
└───────────────────────────┴──────────────────────────────────────┘
```

---

## What to Test

### Producer Tests

```
✓ Message is sent to correct topic
✓ Message key is set correctly (for partitioning)
✓ Message headers are populated
✓ Serialization works (no errors)
✓ Error callback is invoked on failure
✓ Retry behavior on transient errors
✓ Metrics are recorded (send latency, error rate)
```

### Consumer Tests

```
✓ Message is deserialized correctly
✓ Business logic processes the message
✓ Idempotency: duplicate messages handled correctly
✓ Error handling: poison pills don't crash consumer
✓ DLT: failed messages go to dead letter topic
✓ Offset commit: messages are acknowledged
✓ Ordering: per-key ordering is maintained
✓ Concurrency: multi-threaded consumption is safe
```

### Integration Tests

```
✓ Producer → Kafka → Consumer end-to-end flow
✓ Schema Registry integration (register, validate)
✓ Multiple consumers in a group process partitions correctly
✓ Rebalance after consumer join/leave
✓ Transaction: atomic multi-topic publish
✓ Exactly-once: no duplicates under failure
```

---

## Test Data Management

```
Strategies for managing test data:

1. UNIQUE TOPICS PER TEST
   @BeforeEach: Create topic "test-orders-{uuid}"
   @AfterEach: Delete topic
   Pro: Full isolation
   Con: Slow topic creation

2. UNIQUE GROUP IDS PER TEST
   Each test uses a random consumer group ID
   Pro: No offset conflicts between tests
   Con: Topics accumulate data

3. UNIQUE MESSAGE KEYS PER TEST
   Each test uses unique keys for its messages
   Pro: Can share topics safely
   Con: Requires careful key management

4. TEST DATA BUILDERS
   Use builder pattern for test events:

   OrderCreatedEvent testOrder = TestOrderBuilder.anOrder()
       .withId("test-" + UUID.randomUUID())
       .withAmount(99.99)
       .build();
```

---

## CI/CD Integration

```
CI/CD Pipeline with Kafka Tests:

┌──────────┐   ┌──────────────┐   ┌──────────────┐   ┌───────────┐
│  Build   │──►│  Unit Tests  │──►│ Component    │──►│Integration│
│          │   │  (No Kafka)  │   │ Tests        │   │ Tests     │
│          │   │  < 30 sec    │   │(@EmbeddedKafka)│ │(Testcont.)│
│          │   │              │   │ < 2 min      │   │ < 5 min   │
└──────────┘   └──────────────┘   └──────────────┘   └───────────┘
                                                           │
                              ┌────────────────────────────┘
                              ▼
                    ┌──────────────────┐   ┌──────────────┐
                    │ Schema Compat    │──►│   Deploy     │
                    │ Check            │   │              │
                    │ < 30 sec         │   │              │
                    └──────────────────┘   └──────────────┘

Important: Schema compatibility check should be a gate.
           If new schema is incompatible, FAIL the build.
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| No async waiting in tests | Flaky tests | Use Awaitility with timeouts |
| Shared consumer group across tests | Test interference | Unique group ID per test |
| Not testing error paths | Unhandled failures in prod | Test poison pills, timeouts |
| Skipping DLT tests | Silent data loss | Verify DLT receives failed messages |
| Testing only happy path | Fragile prod systems | Test failures, retries, edge cases |
| Using Thread.sleep for waiting | Slow, flaky tests | Use Awaitility.await() |

---

## Best Practices

1. **70/25/5 split** — unit/component/integration tests.
2. **Use Awaitility** for all async assertions — never `Thread.sleep`.
3. **Unique group IDs** per test to avoid offset conflicts.
4. **Test the unhappy path** — poison pills, network errors, timeouts.
5. **Schema compatibility tests in CI** — gate deployments on compatibility.
6. **Test idempotency explicitly** — send the same message twice, verify single processing.
7. **Test consumer group behavior** — add/remove consumers, verify rebalance.
8. **Keep integration tests fast** — use Embedded Kafka, not full Docker.
9. **Use Testcontainers** for realistic tests that need Schema Registry.
10. **Maintain test data builders** — reusable, readable test data creation.

---

## Interview Questions

### Q1: How do you test a Kafka consumer that processes messages asynchronously?

**Answer**: Use a combination of:
1. **Embedded Kafka** (`@EmbeddedKafka`) to provide an in-memory broker.
2. **Produce a test message** to the topic.
3. **Await the result** using Awaitility: `await().atMost(10, SECONDS).untilAsserted(() -> verify(service).process(expected))`.
4. **Verify side effects** — check database state, mock interactions, or assertion on output topics.
5. Never use `Thread.sleep()` — it makes tests slow and flaky.

### Q2: What's the difference between using @EmbeddedKafka and Testcontainers for Kafka testing?

**Answer**: 
- **@EmbeddedKafka**: In-process Kafka broker. Fast startup (~2s), no Docker needed, but it's not a real Kafka — some features (multi-broker, security) may behave differently.
- **Testcontainers**: Runs a real Kafka Docker container. Realistic behavior, supports Schema Registry and multi-broker, but slower (~10-15s startup) and requires Docker.
Use Embedded for component tests (fast feedback) and Testcontainers for integration tests (realistic behavior).

### Q3: How do you prevent test pollution when multiple Kafka tests share the same broker?

**Answer**: 
1. Use unique consumer group IDs per test (e.g., `"test-group-" + UUID.randomUUID()`).
2. Use unique topics per test class or method.
3. Reset consumer offsets before each test.
4. Use unique message keys with test identifiers.
5. Clean up topics after tests if using shared infrastructure.

---

*Next: [02-embedded-kafka-testing.md](./02-embedded-kafka-testing.md) - @EmbeddedKafka Testing*

# Chaos Engineering for Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Why Chaos Engineering?](#why-chaos-engineering)
3. [Failure Scenarios to Test](#failure-scenarios)
4. [Broker Failure Testing](#broker-failure)
5. [Network Partition Testing](#network-partition)
6. [Consumer Failure Testing](#consumer-failure)
7. [Disk Full Simulation](#disk-full)
8. [Tools and Frameworks](#tools)
9. [Implementing Chaos Tests](#implementing-chaos-tests)
10. [Game Days](#game-days)
11. [Common Mistakes](#common-mistakes)
12. [Best Practices](#best-practices)
13. [Interview Questions](#interview-questions)

---

## Introduction

Chaos engineering is the discipline of experimenting on a distributed system to build confidence in the system's capability to withstand turbulent conditions in production. For Kafka systems, this means deliberately injecting failures — broker crashes, network partitions, disk failures — and verifying that your application handles them gracefully.

---

## Why Chaos Engineering?

```
Production Failures Are Inevitable:

"Everything fails, all the time." — Werner Vogels, Amazon CTO

In a Kafka-based system, you WILL encounter:
  ✗ Broker crashes (hardware failure, OOM, bug)
  ✗ Network partitions (cloud networking issues)
  ✗ Consumer crashes (application bugs, memory leaks)
  ✗ Disk full (log retention misconfiguration)
  ✗ Zookeeper/KRaft issues (split-brain, quorum loss)
  ✗ Schema Registry outages
  ✗ Slow consumers (downstream dependency issues)

The question is not IF, but WHEN and HOW your system responds.

Chaos engineering answers:
  "What happens when X fails?"
  "Does our system degrade gracefully?"
  "Do our alerts fire?"
  "Does data get lost?"
  "How long does recovery take?"
```

---

## Failure Scenarios to Test

```
Failure Scenario Matrix:

┌───────────────────────┬──────────────┬─────────────────────────────┐
│ Scenario              │ Severity     │ Expected Behavior           │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Single broker crash   │ Medium       │ Leader election, no data    │
│                       │              │ loss, brief latency spike   │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Majority broker loss  │ Critical     │ Topic unavailable, producer │
│                       │              │ backs up, consumer stalls   │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Network partition     │ High         │ Split-brain risk, producer  │
│ (broker isolation)    │              │ retries, consumer rebalance │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Consumer crash        │ Low-Medium   │ Rebalance, another consumer │
│                       │              │ takes over partitions       │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Slow consumer         │ Medium       │ Consumer lag grows, backpres│
│ (downstream slow)     │              │ sure, potential rebalance   │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Disk full on broker   │ High         │ Broker stops accepting      │
│                       │              │ writes, log retention issues│
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Schema Registry down  │ Low          │ Cached schemas work, new    │
│                       │              │ schemas fail to register    │
├───────────────────────┼──────────────┼─────────────────────────────┤
│ Producer failure      │ Medium       │ Messages buffer, eventual   │
│ (mid-batch)           │              │ timeout, retry or loss      │
└───────────────────────┴──────────────┴─────────────────────────────┘
```

---

## Broker Failure Testing

### Test: Single Broker Crash

```java
@SpringBootTest
@Testcontainers
class BrokerFailureChaosTest {

    // 3-broker cluster
    @Container
    static KafkaContainer broker1 = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
        .withKraft();

    @Test
    void shouldSurviveSingleBrokerCrash() throws Exception {
        // Step 1: Start producing messages
        ExecutorService producer = Executors.newSingleThreadExecutor();
        AtomicInteger sentCount = new AtomicInteger();
        AtomicInteger errorCount = new AtomicInteger();

        producer.submit(() -> {
            while (!Thread.interrupted()) {
                try {
                    kafkaTemplate.send("chaos-topic",
                        "key-" + sentCount.get(),
                        "message-" + sentCount.getAndIncrement()).get(
                            5, TimeUnit.SECONDS);
                    Thread.sleep(100);
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                }
            }
        });

        // Step 2: Let messages flow for 5 seconds
        Thread.sleep(5000);
        int precrashCount = sentCount.get();

        // Step 3: Simulate broker crash
        // In Testcontainers: broker1.stop();
        // In production test: kill -9 the broker process

        // Step 4: Continue producing for 10 seconds
        Thread.sleep(10000);

        // Step 5: Verify
        producer.shutdownNow();

        // Some errors expected during failover
        log.info("Sent: {}, Errors: {}, Error rate: {}%",
            sentCount.get(), errorCount.get(),
            (errorCount.get() * 100.0 / sentCount.get()));

        // Error rate should be < 5% (mostly during leader election)
        assertThat(errorCount.get())
            .isLessThan(sentCount.get() / 20);

        // No data loss — consumed count should match
        // (minus in-flight during crash)
    }
}
```

### What to Measure

```
During Broker Failure:

1. Producer error rate (should spike briefly, then recover)
2. Producer latency (should spike during leader election)
3. Consumer lag (should increase briefly, then catch up)
4. Consumer rebalance time
5. Data loss (ZERO for acks=all with replication)
6. Recovery time (time to return to normal)

Expected Timeline:
  T0: Broker crashes
  T0+1s: Producers start getting errors
  T0+2-5s: Leader election completes
  T0+5s: Producers resume successfully
  T0+5-10s: Consumer rebalances (if affected)
  T0+10-30s: Consumer lag recovers to normal
```

---

## Network Partition Testing

```
Network Partition Scenarios:

Scenario 1: Producer isolated from brokers
┌──────────┐    X    ┌──────────┐
│ Producer │────X────│  Kafka   │
│          │    X    │ Cluster  │
└──────────┘         └──────────┘
  Producer buffers messages, retries, eventually times out.
  acks=all with retries: messages are not lost if buffer doesn't overflow.

Scenario 2: Consumer isolated from brokers
┌──────────┐    X    ┌──────────┐
│ Consumer │────X────│  Kafka   │
│          │    X    │ Cluster  │
└──────────┘         └──────────┘
  Consumer poll times out, session timeout triggers rebalance.
  Other consumers take over its partitions.

Scenario 3: Broker isolated from cluster
┌─────────┐         ┌─────────┐
│Broker 1 │    X    │Broker 2 │
│(isolated)│───X────│Broker 3 │
└─────────┘   X     └─────────┘
  Isolated broker's leadership is revoked.
  New leaders elected on remaining brokers.
  Producers/consumers redirect to new leaders.
```

### Simulating with Docker

```bash
# Isolate a container from the network
docker network disconnect kafka-net kafka-broker-1

# Wait and observe
sleep 30

# Reconnect
docker network connect kafka-net kafka-broker-1

# Verify recovery
kafka-consumer-groups.sh --describe --group my-app --bootstrap-server localhost:9092
```

---

## Consumer Failure Testing

```java
@Test
void shouldRebalanceWhenConsumerCrashes() throws Exception {
    // Start 3 consumers in a group
    List<KafkaConsumer<String, String>> consumers = new ArrayList<>();
    AtomicInteger totalProcessed = new AtomicInteger();

    for (int i = 0; i < 3; i++) {
        KafkaConsumer<String, String> consumer = createConsumer(
            "chaos-group");
        consumer.subscribe(List.of("chaos-topic"));
        consumers.add(consumer);

        // Each consumer polls in a separate thread
        executor.submit(() -> pollLoop(consumer, totalProcessed));
    }

    // Produce messages continuously
    produceMessages("chaos-topic", 1000);

    // Wait for consumers to start processing
    Thread.sleep(5000);

    // Kill one consumer (simulate crash)
    consumers.get(1).close(); // Triggers rebalance

    // Continue producing
    produceMessages("chaos-topic", 1000);

    // Wait for rebalance and processing to complete
    Thread.sleep(30000);

    // Verify: All 2000 messages processed (no loss)
    assertThat(totalProcessed.get()).isGreaterThanOrEqualTo(2000);

    // Verify: Remaining 2 consumers handled rebalance
    // Check consumer lag is back to 0
}
```

---

## Tools and Frameworks

```
Chaos Engineering Tools for Kafka:

┌────────────────────┬─────────────────────────────────────────┐
│ Tool               │ Use Case                                │
├────────────────────┼─────────────────────────────────────────┤
│ Chaos Monkey       │ Random instance termination             │
│ (Netflix)          │ (kill Kafka brokers, consumers)         │
├────────────────────┼─────────────────────────────────────────┤
│ Toxiproxy          │ Network failure simulation              │
│ (Shopify)          │ (latency, bandwidth, disconnects)       │
├────────────────────┼─────────────────────────────────────────┤
│ Pumba              │ Docker container chaos                  │
│                    │ (pause, stop, remove containers)        │
├────────────────────┼─────────────────────────────────────────┤
│ Litmus             │ Kubernetes chaos engineering             │
│                    │ (pod kill, network policies)            │
├────────────────────┼─────────────────────────────────────────┤
│ Chaos Mesh         │ Kubernetes chaos platform               │
│                    │ (pod, network, IO, time chaos)          │
├────────────────────┼─────────────────────────────────────────┤
│ Testcontainers     │ Programmatic container control          │
│ (with Toxiproxy)   │ (start, stop, network manipulation)    │
└────────────────────┴─────────────────────────────────────────┘
```

### Toxiproxy Example

```java
@Container
static ToxiproxyContainer toxiproxy = new ToxiproxyContainer(
    DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.7.0"))
    .withNetwork(network);

@Test
void shouldHandleNetworkLatency() throws Exception {
    ToxiproxyContainer.ContainerProxy kafkaProxy =
        toxiproxy.getProxy(kafka, 9093);

    // Add 500ms latency to all Kafka traffic
    kafkaProxy.toxics()
        .latency("kafka-latency", ToxicDirection.DOWNSTREAM, 500);

    // Produce messages — should succeed but be slower
    long start = System.currentTimeMillis();
    kafkaTemplate.send("test-topic", "key", "value").get(30, TimeUnit.SECONDS);
    long duration = System.currentTimeMillis() - start;

    assertThat(duration).isGreaterThan(500); // At least 500ms due to latency

    // Remove toxic
    kafkaProxy.toxics().get("kafka-latency").remove();
}

@Test
void shouldHandleConnectionReset() throws Exception {
    ToxiproxyContainer.ContainerProxy kafkaProxy =
        toxiproxy.getProxy(kafka, 9093);

    // Cut connection
    kafkaProxy.toxics()
        .resetPeer("kafka-reset", ToxicDirection.DOWNSTREAM, 0);

    // Producer should fail and retry
    assertThatThrownBy(() ->
        kafkaTemplate.send("test-topic", "key", "value")
            .get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class);

    // Restore connection
    kafkaProxy.toxics().get("kafka-reset").remove();

    // Verify recovery
    kafkaTemplate.send("test-topic", "key", "recovery-message")
        .get(10, TimeUnit.SECONDS);
}
```

---

## Game Days

```
Game Day: A structured chaos engineering exercise

BEFORE THE GAME DAY:
  1. Define hypothesis: "If one Kafka broker fails, order
     processing continues with < 1% error rate"
  2. Define scope: Staging environment, non-peak hours
  3. Define rollback: How to quickly restore if things go wrong
  4. Alert the team: Everyone knows it's happening
  5. Set up monitoring dashboards

DURING THE GAME DAY:
  1. Baseline: Record normal metrics for 10 minutes
  2. Inject failure: Kill one broker
  3. Observe: Monitor dashboards for 15 minutes
     - Producer error rate
     - Consumer lag
     - Processing latency
     - Alert firing
  4. Verify: Did the system behave as expected?
  5. Restore: Bring broker back
  6. Recovery: Measure time to return to baseline

AFTER THE GAME DAY:
  1. Document findings
  2. Create action items for gaps
  3. Update runbooks
  4. Schedule next game day
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Only testing in staging | Prod config differs | Test in prod (carefully) |
| No hypothesis before experiment | Unclear results | Define expected behavior first |
| No rollback plan | Extended outage | Always have a "big red button" |
| Testing too many failures at once | Can't isolate issues | One failure at a time |
| Not monitoring during chaos | Missed observations | Set up dashboards before testing |
| No follow-up on findings | Same failures in prod | Create and track action items |

---

## Best Practices

1. **Start small** — kill one consumer, not the entire cluster.
2. **Define hypotheses** — "We expect X when Y fails."
3. **Monitor everything** — dashboards for all key metrics during tests.
4. **Have a rollback plan** — know how to restore in seconds.
5. **Automate chaos tests** — run regularly, not just one-off.
6. **Test in production** — staging ≠ production. Start with read-only chaos.
7. **Document findings** — share with the team, update runbooks.
8. **Gradually increase scope** — single instance → multi-instance → datacenter.
9. **Celebrate discoveries** — finding problems in tests is better than in production.

---

## Interview Questions

### Q1: What happens when a Kafka broker crashes in a 3-broker cluster with replication factor 3?

**Answer**: (1) The controller detects the broker failure (via heartbeat timeout). (2) For partitions where the crashed broker was leader, a new leader is elected from the ISR (In-Sync Replicas). (3) Producers and consumers discover the new leader via metadata refresh. (4) If `acks=all` and `min.insync.replicas=2`, no data is lost because data was replicated to at least 2 brokers before acknowledgment. (5) There's a brief latency spike (1-5 seconds) during leader election. (6) Consumer groups may rebalance if consumers were connected to the crashed broker.

### Q2: How would you test that your Kafka consumer handles a network partition gracefully?

**Answer**: Using Toxiproxy or Docker network manipulation: (1) Start a consumer processing messages normally. (2) Inject a network partition between the consumer and Kafka brokers. (3) Verify the consumer detects the partition (session timeout fires). (4) Verify consumer group rebalances and other consumers take over. (5) Restore the network. (6) Verify the previously-partitioned consumer rejoins and gets partitions assigned. (7) Verify no messages were lost or duplicated (check for at-least-once guarantees and idempotency).

### Q3: What is a Game Day and how would you run one for a Kafka-based system?

**Answer**: A Game Day is a structured chaos engineering exercise where the team deliberately injects failures into the system and observes behavior. For Kafka: (1) Define a hypothesis ("Order processing survives a broker failure"). (2) Set up monitoring dashboards. (3) Inject the failure (kill a broker). (4) Observe metrics: producer errors, consumer lag, processing latency. (5) Verify alerts fire correctly. (6) Restore the system. (7) Document findings and create action items. Start in staging, graduate to production. Run monthly to build confidence and discover regressions.

---

*This concludes the Testing section. Next: [Monitoring and Observability](../kafka-monitoring/01-monitoring-overview.md)*

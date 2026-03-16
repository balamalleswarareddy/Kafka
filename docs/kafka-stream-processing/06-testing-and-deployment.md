# Kafka Streams Testing and Deployment

## Table of Contents
1. [TopologyTestDriver](#topology-test-driver)
2. [Testing Stateful Operations](#stateful-testing)
3. [Testing Windowed Operations](#windowed-testing)
4. [Integration Testing](#integration-testing)
5. [Deployment Strategies](#deployment)
6. [Scaling Kafka Streams](#scaling)
7. [Monitoring Kafka Streams](#monitoring)
8. [Interview Questions](#interview-questions)

---

## TopologyTestDriver

```java
@Test
void testOrderProcessingTopology() {
    // Build topology
    StreamsBuilder builder = new StreamsBuilder();
    buildOrderTopology(builder);
    Topology topology = builder.build();

    Properties props = new Properties();
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");

    try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
        // Create test topics
        TestInputTopic<String, Order> inputTopic = driver.createInputTopic(
            "orders", new StringSerializer(), new JsonSerializer<>());
        TestOutputTopic<String, EnrichedOrder> outputTopic = driver.createOutputTopic(
            "enriched-orders", new StringDeserializer(), new JsonDeserializer<>());

        // Send test data
        inputTopic.pipeInput("ord-1", new Order("ord-1", "cust-1", 100.0));
        inputTopic.pipeInput("ord-2", new Order("ord-2", "cust-2", 200.0));

        // Verify output
        List<EnrichedOrder> results = outputTopic.readValuesToList();
        assertThat(results).hasSize(2);
        assertThat(results.get(0).getOrderId()).isEqualTo("ord-1");
    }
}
```

---

## Testing Stateful Operations

```java
@Test
void testOrderCountAggregation() {
    try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
        TestInputTopic<String, Order> input = driver.createInputTopic("orders",
            new StringSerializer(), orderSerializer);

        // Send 3 orders for customer-1
        input.pipeInput("ord-1", new Order("ord-1", "cust-1", 100));
        input.pipeInput("ord-2", new Order("ord-2", "cust-1", 200));
        input.pipeInput("ord-3", new Order("ord-3", "cust-1", 300));

        // Query state store
        KeyValueStore<String, Long> store = 
            driver.getKeyValueStore("customer-order-counts");
        
        assertThat(store.get("cust-1")).isEqualTo(3L);
    }
}
```

---

## Deployment Strategies

```
Kafka Streams Deployment Options:

1. Standalone JAR:
   java -jar order-streams-app.jar
   - Simple deployment
   - Scale by running multiple instances

2. Kubernetes Deployment:
   apiVersion: apps/v1
   kind: Deployment
   spec:
     replicas: 6  # Match partition count
     template:
       spec:
         containers:
         - name: order-streams
           image: order-streams:latest
           resources:
             requests:
               memory: "2Gi"
               cpu: "1"

3. Spring Boot:
   @EnableKafkaStreams
   Deploy as standard Spring Boot app
   
Scaling Rules:
  Max instances = number of input partitions
  Each instance gets assigned partitions
  State stores are partitioned accordingly
```

---

## Scaling Kafka Streams

```
Parallelism Model:

num.stream.threads = 2 (per instance)
Input partitions = 12

Instance 1 (2 threads):
  Thread-1: Tasks for P0, P1, P2
  Thread-2: Tasks for P3, P4, P5

Instance 2 (2 threads):
  Thread-3: Tasks for P6, P7, P8
  Thread-4: Tasks for P9, P10, P11

Total parallelism = num_instances × num_stream_threads
Must be <= number of input partitions

Scaling up:
  Add instance 3 → tasks redistributed
  Each instance handles fewer partitions
  
Scaling down:
  Remove instance → tasks redistributed
  Remaining instances handle more partitions
  State stores rebuilt from changelog topics
```

---

## Monitoring Kafka Streams

```java
// Key metrics
KafkaStreams streams = new KafkaStreams(topology, props);

// State listener
streams.setStateListener((newState, oldState) -> {
    log.info("Streams state changed: {} → {}", oldState, newState);
    // States: CREATED, REBALANCING, RUNNING, PENDING_SHUTDOWN, 
    //         NOT_RUNNING, PENDING_ERROR, ERROR
});

// Metrics
Map<MetricName, ? extends Metric> metrics = streams.metrics();
// Key metrics to monitor:
// process-rate: Records processed per second
// process-latency-avg: Average processing latency
// commit-rate: Commits per second
// poll-rate: Poll calls per second
// task-created-rate: Task creation rate (indicates rebalancing)
```

---

## Interview Questions

### Q1: How do you test Kafka Streams topologies?

**Answer:**
Use `TopologyTestDriver` for unit testing — it simulates Kafka without a running broker. Create `TestInputTopic` to pipe records and `TestOutputTopic` to verify output. For stateful tests, access state stores directly via `driver.getKeyValueStore()`. For windowed tests, use `advanceWallClockTime()` to simulate time progression. For integration tests, use `@EmbeddedKafka` or Testcontainers for end-to-end verification.

### Q2: How does Kafka Streams scale?

**Answer:**
Kafka Streams scales by distributing tasks across instances and threads. The maximum parallelism equals the number of input partitions. Each instance can run multiple stream threads (`num.stream.threads`). Adding instances triggers rebalancing, redistributing tasks. State stores are partitioned and rebuilt from changelog topics when tasks move. Standby replicas (`num.standby.replicas`) reduce recovery time by maintaining warm copies of state stores on other instances.

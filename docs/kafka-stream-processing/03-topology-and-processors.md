# Kafka Streams Topology and Processors

## Table of Contents
1. [Topology Architecture](#topology)
2. [DSL vs Processor API](#dsl-vs-processor)
3. [Stream Operations](#stream-operations)
4. [Branching and Routing](#branching)
5. [Error Handling in Streams](#error-handling)
6. [Testing Kafka Streams](#testing)
7. [Interview Questions](#interview-questions)

---

## Topology Architecture

```
Kafka Streams Topology:

Source ──► Processor ──► Processor ──► Sink
(Topic)      │              │          (Topic)
             │              │
             ▼              ▼
        State Store    State Store

A topology is a DAG (Directed Acyclic Graph) of:
- Source processors: Read from Kafka topics
- Stream processors: Transform/aggregate data
- Sink processors: Write to Kafka topics
- State stores: Local storage for stateful operations
```

---

## DSL vs Processor API

```java
// HIGH-LEVEL DSL (Recommended for most cases)
StreamsBuilder builder = new StreamsBuilder();
KStream<String, Order> orders = builder.stream("orders");

orders.filter((key, order) -> order.getAmount() > 100)
      .mapValues(order -> new EnrichedOrder(order, "HIGH_VALUE"))
      .to("high-value-orders");

// LOW-LEVEL PROCESSOR API (Full control)
Topology topology = new Topology();
topology.addSource("source", "orders")
    .addProcessor("filter", () -> new Processor<String, Order, String, Order>() {
        @Override
        public void process(Record<String, Order> record) {
            if (record.value().getAmount() > 100) {
                context().forward(record);
            }
        }
    }, "source")
    .addSink("sink", "high-value-orders", "filter");
```

---

## Stream Operations

```java
StreamsBuilder builder = new StreamsBuilder();
KStream<String, Order> orders = builder.stream("orders");

// filter
orders.filter((key, order) -> order.getStatus().equals("ACTIVE"));

// map (changes key and value)
orders.map((key, order) -> KeyValue.pair(order.getCustomerId(), order.toEvent()));

// mapValues (changes value only, preserves key/partitioning)
orders.mapValues(order -> new OrderDTO(order));

// flatMap (one-to-many)
orders.flatMapValues(order -> order.getItems()); // Stream of items

// peek (side effects without modifying stream)
orders.peek((key, order) -> log.info("Processing order: {}", key));

// branch (split stream)
Map<String, KStream<String, Order>> branches = orders.split(Named.as("split-"))
    .branch((key, order) -> order.getAmount() > 1000, Branched.as("high"))
    .branch((key, order) -> order.getAmount() > 100, Branched.as("medium"))
    .defaultBranch(Branched.as("low"));

KStream<String, Order> highValue = branches.get("split-high");
KStream<String, Order> medValue = branches.get("split-medium");
KStream<String, Order> lowValue = branches.get("split-low");

// merge
KStream<String, Order> merged = highValue.merge(medValue);

// selectKey (re-key for repartitioning)
orders.selectKey((key, order) -> order.getRegion());

// through (write to intermediate topic)
orders.through("orders-repartitioned");

// groupByKey / groupBy (for aggregation)
KGroupedStream<String, Order> grouped = orders.groupByKey();
KGroupedStream<String, Order> regrouped = orders.groupBy(
    (key, order) -> order.getCustomerId());
```

---

## Error Handling in Streams

```java
// Deserialization error handler
props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
    LogAndContinueExceptionHandler.class);
// Options:
// LogAndContinueExceptionHandler: Skip bad records, log warning
// LogAndFailExceptionHandler: Stop processing (default)

// Production error handler  
props.put(StreamsConfig.DEFAULT_PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG,
    DefaultProductionExceptionHandler.class);

// Custom deserialization handler
public class CustomDeserHandler implements DeserializationExceptionHandler {
    @Override
    public DeserializationHandlerResponse handle(ProcessorContext context,
            ConsumerRecord<byte[], byte[]> record, Exception exception) {
        log.error("Deser error: topic={}, partition={}, offset={}", 
            record.topic(), record.partition(), record.offset(), exception);
        // CONTINUE = skip record, FAIL = stop processing
        return DeserializationHandlerResponse.CONTINUE;
    }
}

// Uncaught exception handler
streams.setUncaughtExceptionHandler((exception) -> {
    log.error("Uncaught exception in Kafka Streams", exception);
    return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
});
```

---

## Testing Kafka Streams

```java
@Test
void testOrderFilterTopology() {
    StreamsBuilder builder = new StreamsBuilder();
    // Build your topology
    KStream<String, Order> orders = builder.stream("orders");
    orders.filter((k, v) -> v.getAmount() > 100).to("high-value-orders");
    
    Topology topology = builder.build();
    
    try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
        TestInputTopic<String, Order> input = driver.createInputTopic(
            "orders", new StringSerializer(), new OrderSerializer());
        TestOutputTopic<String, Order> output = driver.createOutputTopic(
            "high-value-orders", new StringDeserializer(), new OrderDeserializer());
        
        // Send test records
        input.pipeInput("key1", new Order("ORD-1", 50));   // Below threshold
        input.pipeInput("key2", new Order("ORD-2", 200));  // Above threshold
        
        // Verify output
        assertThat(output.readValuesToList()).hasSize(1);
        assertThat(output.readValue().getAmount()).isEqualTo(200);
    }
}
```

---

## Interview Questions

### Q1: What is a Kafka Streams topology?

**Answer:**
A topology is a directed acyclic graph (DAG) of stream processing nodes: source processors (read from topics), stream processors (transform, filter, aggregate), sink processors (write to topics), and state stores (local storage for stateful operations). The topology defines the data flow and processing logic. Kafka Streams parallelizes by splitting the topology into tasks based on input partition count.

### Q2: When would you use the Processor API over the DSL?

**Answer:**
The Processor API is needed when: (1) You need fine-grained control over processing (e.g., custom scheduling, punctuators); (2) You need to access processor context directly; (3) You need to forward records to specific child processors; (4) The DSL doesn't support your use case (e.g., complex conditional routing). The DSL covers ~90% of use cases and should be preferred for readability and maintainability.

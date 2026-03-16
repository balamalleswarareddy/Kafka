# Kafka Consumer Performance Tuning

## Table of Contents
1. [Introduction](#introduction)
2. [Fetch Configuration](#fetch-configuration)
3. [Poll Loop Optimization](#poll-loop-optimization)
4. [Deserialization Performance](#deserialization-performance)
5. [Processing Optimization](#processing-optimization)
6. [Memory Tuning](#memory-tuning)
7. [Consumer Lag Reduction](#consumer-lag-reduction)
8. [Monitoring Consumer Performance](#monitoring-consumer-performance)
9. [Spring Boot Performance Settings](#spring-boot-performance-settings)
10. [Benchmarking Consumers](#benchmarking-consumers)
11. [Common Mistakes](#common-mistakes)
12. [Interview Questions](#interview-questions)

---

## Introduction

Consumer performance tuning involves optimizing the fetch pipeline, processing logic, and resource usage to maximize throughput while keeping latency within acceptable bounds.

---

## Fetch Configuration

### Key Fetch Settings

```java
// How much data to fetch per request
config.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);          // Default: 1 byte
config.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 52428800);   // Default: 50 MB
config.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1048576); // Default: 1 MB

// How long to wait for data
config.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);      // Default: 500ms

// How many records to return per poll
config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);        // Default: 500
```

```
Fetch Flow:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Consumer sends FetchRequest to broker:                   │
│  - "Give me data from partitions P0, P1, P2"             │
│  - "At least fetch.min.bytes of data"                     │
│  - "Wait up to fetch.max.wait.ms if not enough data"     │
│  - "Max fetch.max.bytes total"                            │
│  - "Max max.partition.fetch.bytes per partition"           │
│                                                           │
│  Broker responds when:                                    │
│  1. fetch.min.bytes of data available, OR                 │
│  2. fetch.max.wait.ms elapsed                             │
│                                                           │
│  High Throughput:                                         │
│  fetch.min.bytes = 65536 (64KB) ← Wait for more data     │
│  fetch.max.wait.ms = 500        ← Acceptable wait        │
│                                                           │
│  Low Latency:                                             │
│  fetch.min.bytes = 1            ← Return immediately      │
│  fetch.max.wait.ms = 100        ← Short wait             │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

### Throughput vs Latency

```
┌────────────────────┬──────────────────┬─────────────────┐
│ Profile            │ Settings          │ Result           │
│───────────────────│─────────────────│────────────────│
│ High Throughput    │ fetch.min=64KB   │ ~500K msg/sec    │
│                    │ fetch.max.wait=500│ ~500ms latency   │
│                    │ max.poll.records  │                  │
│                    │   =1000           │                  │
│                    │ max.partition     │                  │
│                    │   .fetch=5MB      │                  │
│                    │                   │                  │
│ Low Latency        │ fetch.min=1      │ ~50K msg/sec     │
│                    │ fetch.max.wait=100│ ~10ms latency    │
│                    │ max.poll.records  │                  │
│                    │   =100            │                  │
│                    │                   │                  │
│ Balanced           │ fetch.min=1KB    │ ~200K msg/sec    │
│                    │ fetch.max.wait=200│ ~200ms latency   │
│                    │ max.poll.records  │                  │
│                    │   =500            │                  │
└────────────────────┴──────────────────┴─────────────────┘
```

---

## Poll Loop Optimization

### Optimal Poll Configuration

```java
// Tune max.poll.records for your processing time
// Rule: batch_processing_time < max.poll.interval.ms

// If each record takes 10ms to process:
// max.poll.records = 500 → 5 seconds per batch ✓
// max.poll.records = 5000 → 50 seconds per batch ✓ (if max.poll.interval allows)
// max.poll.records = 50000 → 500 seconds → EXCEEDS max.poll.interval!

config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000); // 5 min
```

### Batch Processing for Throughput

```java
@KafkaListener(topics = "events", groupId = "batch-group",
               containerFactory = "batchFactory")
public void processBatch(List<ConsumerRecord<String, Event>> records) {
    // Batch database operations for throughput
    List<Event> events = records.stream()
        .map(ConsumerRecord::value)
        .toList();
    
    // Single batch insert instead of N individual inserts
    eventRepository.saveAll(events);  // 10x faster than individual saves
}

@Bean
public ConcurrentKafkaListenerContainerFactory<String, Object>
        batchFactory(ConsumerFactory<String, Object> cf) {
    var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
    factory.setConsumerFactory(cf);
    factory.setBatchListener(true);  // Enable batch listener
    factory.setConcurrency(6);
    return factory;
}
```

---

## Deserialization Performance

```
Deserializer Performance:
┌──────────────────────────────────────────────────────────┐
│ Format      │ Deser Time (1M msgs) │ Memory Usage         │
│────────────│─────────────────────│────────────────────│
│ byte[]      │ ~0.5s               │ Minimal               │
│ String      │ ~1s                 │ Low                   │
│ Avro        │ ~2s                 │ Low                   │
│ Protobuf    │ ~2s                 │ Low                   │
│ JSON/Jackson│ ~5s                 │ Medium (object alloc) │
│ Java Serial │ ~15s                │ High                  │
└──────────────────────────────────────────────────────────┘

Tips for JSON deserialization:
- Reuse ObjectMapper instances
- Disable unused features
- Use @JsonIgnoreProperties(ignoreUnknown = true)
- Consider byte[] + lazy deserialization
```

---

## Processing Optimization

### Async Processing Pattern

```java
// Decouple polling from processing for maximum throughput
@KafkaListener(topics = "events", groupId = "async-group")
public void consume(List<ConsumerRecord<String, Event>> records,
                    Acknowledgment ack) {
    
    // Parallel processing of independent records
    List<CompletableFuture<Void>> futures = records.stream()
        .map(record -> CompletableFuture.runAsync(
            () -> process(record.value()), processingExecutor))
        .toList();
    
    // Wait for all to complete
    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    
    ack.acknowledge();
}
```

### Batch Database Operations

```java
@Service
public class BatchProcessor {
    
    @Autowired
    private JdbcTemplate jdbc;

    public void processBatch(List<Order> orders) {
        // BAD: Individual inserts
        // for (Order order : orders) {
        //     jdbc.update("INSERT INTO orders ...", order);
        // }
        // Time: N * (roundtrip + write) ≈ N * 5ms = 2.5s for 500 records
        
        // GOOD: Batch insert
        jdbc.batchUpdate(
            "INSERT INTO orders (id, customer_id, total) VALUES (?, ?, ?)",
            new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    ps.setString(1, orders.get(i).getId());
                    ps.setString(2, orders.get(i).getCustomerId());
                    ps.setBigDecimal(3, orders.get(i).getTotal());
                }
                @Override
                public int getBatchSize() { return orders.size(); }
            }
        );
        // Time: 1 * (roundtrip + bulk write) ≈ 50ms for 500 records (50x faster!)
    }
}
```

---

## Memory Tuning

```
Consumer Memory Usage:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Fetch Buffer: max.partition.fetch.bytes * num_partitions │
│  Example: 1MB * 6 partitions = 6MB per consumer          │
│                                                           │
│  Poll Buffer: max.poll.records * avg_message_size         │
│  Example: 500 * 1KB = 500KB                              │
│                                                           │
│  Deserialized Objects: Depends on object size and GC      │
│  Processing Buffer: Application-specific                  │
│                                                           │
│  Total per consumer: ~10-50MB typical                     │
│  Total for 6 consumers: ~60-300MB                         │
│                                                           │
│  Optimization:                                            │
│  - Reduce max.partition.fetch.bytes if memory constrained │
│  - Process and release records quickly (avoid buffering)  │
│  - Use streaming processing instead of collecting lists   │
└──────────────────────────────────────────────────────────┘
```

---

## Consumer Lag Reduction

```
Strategies to reduce consumer lag:
┌──────────────────────────────────────────────────────────┐
│ Strategy               │ Impact   │ Complexity           │
│───────────────────────│─────────│────────────────────│
│ Add more consumers     │ HIGH     │ LOW (if partitions   │
│                        │          │ available)            │
│ Increase partitions    │ HIGH     │ MEDIUM               │
│ Batch processing       │ HIGH     │ LOW                   │
│ Optimize processing    │ MEDIUM   │ VARIES                │
│ Increase fetch size    │ MEDIUM   │ LOW                   │
│ Reduce commit frequency│ LOW      │ LOW                   │
│ Async processing       │ HIGH     │ HIGH                  │
│ Use lz4 compression    │ MEDIUM   │ LOW (producer side)   │
└──────────────────────────────────────────────────────────┘

Priority order:
1. Add consumers (up to partition count)
2. Batch database/API operations  
3. Increase max.poll.records
4. Optimize processing code
5. Add partitions (last resort - breaks key routing)
```

---

## Monitoring Consumer Performance

```java
// Key consumer metrics to monitor
@Component
public class ConsumerMetrics {

    @Autowired
    private MeterRegistry meterRegistry;

    @KafkaListener(topics = "orders", groupId = "monitored-group")
    public void consume(ConsumerRecord<String, Order> record) {
        long processingStart = System.nanoTime();
        
        try {
            orderService.process(record.value());
            
            // Processing time metric
            meterRegistry.timer("kafka.consumer.processing.time",
                "topic", record.topic())
                .record(System.nanoTime() - processingStart, TimeUnit.NANOSECONDS);
                
            // Lag metric
            meterRegistry.gauge("kafka.consumer.offset.lag",
                Tags.of("partition", String.valueOf(record.partition())),
                record, r -> {
                    // Approximate lag
                    return System.currentTimeMillis() - r.timestamp();
                });
                
        } catch (Exception e) {
            meterRegistry.counter("kafka.consumer.errors",
                "topic", record.topic()).increment();
        }
    }
}
```

---

## Spring Boot Performance Settings

```yaml
# application.yml - Performance-tuned consumer
spring:
  kafka:
    consumer:
      group-id: order-processing
      auto-offset-reset: earliest
      enable-auto-commit: false
      max-poll-records: 500
      fetch-min-size: 1024           # 1KB min fetch
      fetch-max-wait: 200            # 200ms max wait
      properties:
        max.partition.fetch.bytes: 1048576   # 1MB per partition
        max.poll.interval.ms: 300000          # 5 min
        session.timeout.ms: 45000
        heartbeat.interval.ms: 3000
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    listener:
      type: batch                    # Batch listener for throughput
      concurrency: 6                 # Match partition count
      ack-mode: manual_immediate
```

---

## Benchmarking Consumers

```bash
# Built-in consumer benchmark
kafka-consumer-perf-test.sh \
  --bootstrap-server broker1:9092 \
  --topic perf-test \
  --messages 1000000 \
  --threads 3 \
  --group perf-test-group

# Output:
# start.time, end.time, data.consumed.in.MB, MB.sec, 
# data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, 
# fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
```

---

## Common Mistakes

### Mistake 1: Processing One Record at a Time with DB

```java
// BAD: Individual DB call per record
@KafkaListener(topics = "orders")
public void process(Order order) {
    orderRepository.save(order);  // 5ms per record × 500 = 2.5 seconds!
}

// GOOD: Batch processing
@KafkaListener(topics = "orders", containerFactory = "batchFactory")
public void processBatch(List<Order> orders) {
    orderRepository.saveAll(orders);  // 50ms for 500 records!
}
```

### Mistake 2: Ignoring max.poll.interval.ms

```java
// BAD: Long processing without adjusting poll interval
@KafkaListener(topics = "reports")
public void generateReport(ReportRequest request) {
    reportService.generate(request);  // Takes 10 minutes!
    // Consumer kicked from group after max.poll.interval.ms (5 min)!
}

// GOOD: Adjust poll interval OR process async
config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 900000);  // 15 min
config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);  // 1 at a time
```

---

## Interview Questions

### Q1: How would you optimize a slow Kafka consumer?

**Answer:**
Follow this order: (1) Enable batch processing with `setBatchListener(true)` and batch database operations; (2) Scale consumers up to partition count via `concurrency` setting; (3) Tune fetch settings (`fetch.min.bytes`, `max.poll.records`) for larger, more efficient fetches; (4) Optimize processing logic (caching, connection pooling, async I/O); (5) If still insufficient, increase topic partition count for more parallelism.

### Q2: How do you handle backpressure in a Kafka consumer?

**Answer:**
Use `consumer.pause()` and `consumer.resume()` to control the flow when downstream systems are slow. When processing capacity is exceeded, pause the assigned partitions—the consumer continues sending heartbeats but stops fetching data. Resume when capacity is available. Alternatively, tune `max.poll.records` to limit batch size, or use a bounded queue between the poll thread and worker threads.

### Q3: What is the relationship between max.poll.records and max.poll.interval.ms?

**Answer:**
`max.poll.records` controls how many records a single `poll()` returns. `max.poll.interval.ms` is the maximum time allowed between `poll()` calls before the consumer is kicked from the group. They're related because: `processing_time_per_batch ≈ max.poll.records × time_per_record`. This must be less than `max.poll.interval.ms`. If processing is slow, reduce `max.poll.records` or increase `max.poll.interval.ms`.

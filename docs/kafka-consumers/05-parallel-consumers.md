# Parallel Consumers and Concurrency Patterns

## Table of Contents
1. [Introduction](#introduction)
2. [Consumer Threading Model](#consumer-threading-model)
3. [Scaling with Consumer Groups](#scaling-with-consumer-groups)
4. [Multi-Threaded Consumer Patterns](#multi-threaded-consumer-patterns)
5. [Thread Safety Concerns](#thread-safety-concerns)
6. [Concurrent Processing with Ordering](#concurrent-processing-with-ordering)
7. [Spring Boot Concurrency](#spring-boot-concurrency)
8. [Backpressure Handling](#backpressure-handling)
9. [Common Mistakes](#common-mistakes)
10. [Interview Questions](#interview-questions)

---

## Introduction

Scaling Kafka consumers requires understanding the relationship between partitions, consumer instances, and threads. This document covers all patterns for parallel consumption.

---

## Consumer Threading Model

```
Kafka Consumer Threading Rules:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  Rule 1: KafkaConsumer is NOT thread-safe                 │
│    - Only one thread can call poll() at a time            │
│    - Calling from multiple threads → ConcurrentModError   │
│                                                           │
│  Rule 2: Parallelism via MULTIPLE consumers (recommended) │
│    - Each consumer instance in its own thread             │
│    - Consumer group handles partition assignment           │
│    - Maximum parallelism = number of partitions           │
│                                                           │
│  Rule 3: Alternative: Single consumer + worker pool       │
│    - One thread calls poll()                              │
│    - Records dispatched to worker threads                 │
│    - More complex offset management                       │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Scaling with Consumer Groups

```
Scaling Pattern:

1 Consumer (sequential):
  ┌──────────┐
  │Consumer-1│ ← [P0, P1, P2, P3, P4, P5]
  └──────────┘
  Throughput: X msg/sec

3 Consumers (parallel):
  ┌──────────┐ ┌──────────┐ ┌──────────┐
  │Consumer-1│ │Consumer-2│ │Consumer-3│
  │[P0, P1]  │ │[P2, P3]  │ │[P4, P5]  │
  └──────────┘ └──────────┘ └──────────┘
  Throughput: ~3X msg/sec

6 Consumers (max parallel):
  ┌────┐ ┌────┐ ┌────┐ ┌────┐ ┌────┐ ┌────┐
  │C1  │ │C2  │ │C3  │ │C4  │ │C5  │ │C6  │
  │[P0]│ │[P1]│ │[P2]│ │[P3]│ │[P4]│ │[P5]│
  └────┘ └────┘ └────┘ └────┘ └────┘ └────┘
  Throughput: ~6X msg/sec (maximum)
```

---

## Multi-Threaded Consumer Patterns

### Pattern 1: One Consumer Per Thread

```java
public class ConsumerThread implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final AtomicBoolean running = new AtomicBoolean(true);
    
    public ConsumerThread(Properties props) {
        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of("orders"));
    }
    
    @Override
    public void run() {
        try {
            while (running.get()) {
                ConsumerRecords<String, String> records = 
                    consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    process(record);
                }
                consumer.commitAsync();
            }
        } finally {
            consumer.commitSync();
            consumer.close();
        }
    }
    
    public void shutdown() { running.set(false); }
}

// Launch multiple consumers
int numConsumers = 6; // = number of partitions
ExecutorService executor = Executors.newFixedThreadPool(numConsumers);
List<ConsumerThread> consumers = new ArrayList<>();

for (int i = 0; i < numConsumers; i++) {
    ConsumerThread ct = new ConsumerThread(props);
    consumers.add(ct);
    executor.submit(ct);
}
```

### Pattern 2: Single Consumer + Worker Pool

```java
public class ConsumerWithWorkerPool {
    private final KafkaConsumer<String, String> consumer;
    private final ExecutorService workerPool;
    private final Map<TopicPartition, Long> offsets = new ConcurrentHashMap<>();
    
    public ConsumerWithWorkerPool(Properties props, int workerCount) {
        this.consumer = new KafkaConsumer<>(props);
        this.workerPool = Executors.newFixedThreadPool(workerCount);
    }
    
    public void run() {
        consumer.subscribe(List.of("orders"));
        
        while (true) {
            ConsumerRecords<String, String> records = 
                consumer.poll(Duration.ofMillis(100));
            
            // Submit each record to worker pool
            List<Future<?>> futures = new ArrayList<>();
            for (ConsumerRecord<String, String> record : records) {
                futures.add(workerPool.submit(() -> {
                    process(record);
                    // Track offsets per partition
                    offsets.merge(
                        new TopicPartition(record.topic(), record.partition()),
                        record.offset() + 1,
                        Math::max
                    );
                }));
            }
            
            // Wait for all workers to complete
            for (Future<?> f : futures) {
                f.get();
            }
            
            // Commit tracked offsets
            Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
            offsets.forEach((tp, offset) -> 
                commits.put(tp, new OffsetAndMetadata(offset)));
            consumer.commitSync(commits);
        }
    }
}
```

### Pattern 3: Per-Key Thread Affinity

```java
public class KeyAffinityConsumer {
    private final Map<Integer, ExecutorService> partitionExecutors = 
        new ConcurrentHashMap<>();
    
    @KafkaListener(topics = "orders", groupId = "keyed-group")
    public void consume(ConsumerRecord<String, Order> record,
                        Acknowledgment ack) {
        int partition = record.partition();
        
        // One single-threaded executor per partition
        // Guarantees ordering within partition
        ExecutorService executor = partitionExecutors.computeIfAbsent(
            partition, k -> Executors.newSingleThreadExecutor());
        
        executor.submit(() -> {
            try {
                process(record.value());
                ack.acknowledge();
            } catch (Exception e) {
                log.error("Processing failed", e);
            }
        });
    }
}
```

---

## Thread Safety Concerns

```
Thread Safety Rules:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  KafkaConsumer: NOT thread-safe                           │
│  - Never share between threads                            │
│  - Only wakeup() is thread-safe                           │
│                                                           │
│  KafkaProducer: Thread-safe                               │
│  - Can be shared across threads                           │
│  - Single instance recommended                            │
│                                                           │
│  KafkaTemplate (Spring): Thread-safe                      │
│  - Wraps thread-safe producer                             │
│  - Safe to @Autowire and share                            │
│                                                           │
│  ConsumerRecords: Immutable, thread-safe for reading      │
│  - Safe to pass to worker threads                         │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Concurrent Processing with Ordering

```
Challenge: Process messages in parallel BUT maintain per-key ordering

Solution: Route by key to fixed threads

Thread Pool (4 threads):
  Thread-0: Processes all records with key hash % 4 == 0
  Thread-1: Processes all records with key hash % 4 == 1
  Thread-2: Processes all records with key hash % 4 == 2
  Thread-3: Processes all records with key hash % 4 == 3

key="user-A" → hash % 4 = 2 → Thread-2 (always)
key="user-B" → hash % 4 = 0 → Thread-0 (always)

Same key always goes to same thread → ordering preserved!
Different keys can run in parallel → high throughput!
```

```java
@Component
public class OrderedParallelConsumer {
    
    private final ExecutorService[] workers;
    private final int numWorkers = 8;
    
    public OrderedParallelConsumer() {
        workers = new ExecutorService[numWorkers];
        for (int i = 0; i < numWorkers; i++) {
            workers[i] = Executors.newSingleThreadExecutor();
        }
    }
    
    @KafkaListener(topics = "events", groupId = "parallel-group")
    public void consume(ConsumerRecord<String, Event> record) {
        String key = record.key();
        int workerIndex = Math.abs(key.hashCode()) % numWorkers;
        
        workers[workerIndex].submit(() -> {
            process(record.value());
        });
    }
}
```

---

## Spring Boot Concurrency

```java
@Configuration
public class ConcurrencyConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
            concurrentFactory(ConsumerFactory<String, Object> cf) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        
        // Creates 6 consumer threads (one per partition ideally)
        factory.setConcurrency(6);
        
        return factory;
    }
}

// Usage
@KafkaListener(
    topics = "orders",
    groupId = "order-group",
    concurrency = "6"  // Override factory concurrency
)
public void processOrder(Order order) {
    // Each of the 6 threads handles different partitions
    // Thread-1: partitions [0]
    // Thread-2: partitions [1]
    // ... etc.
    orderService.process(order);
}
```

---

## Backpressure Handling

```java
// Pause/resume for backpressure
@Component
public class BackpressureConsumer {
    
    private final AtomicInteger processingCount = new AtomicInteger(0);
    private static final int MAX_CONCURRENT = 1000;
    
    @KafkaListener(topics = "events", groupId = "bp-group")
    public void consume(ConsumerRecord<String, Event> record,
                        Consumer<?, ?> consumer) {
        
        // Backpressure: pause if too many in-flight
        if (processingCount.get() > MAX_CONCURRENT) {
            consumer.pause(consumer.assignment());
            while (processingCount.get() > MAX_CONCURRENT / 2) {
                Thread.sleep(100);
            }
            consumer.resume(consumer.assignment());
        }
        
        processingCount.incrementAndGet();
        try {
            process(record.value());
        } finally {
            processingCount.decrementAndGet();
        }
    }
}
```

---

## Common Mistakes

### Mistake 1: Sharing Consumer Across Threads

```java
// BAD: Multiple threads using same consumer
KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
// Thread 1: consumer.poll()
// Thread 2: consumer.poll()  → ConcurrentModificationException!

// GOOD: One consumer per thread
// Each thread creates its own consumer with same group.id
```

### Mistake 2: Setting Concurrency Higher Than Partitions

```java
// BAD: 12 threads for 6 partitions (6 threads idle)
@KafkaListener(topics = "orders", concurrency = "12")

// GOOD: Match partition count
@KafkaListener(topics = "orders", concurrency = "6")
```

---

## Interview Questions

### Q1: How do you scale Kafka consumer processing?

**Answer:**
Three approaches: (1) Scale consumer instances up to the partition count (each instance gets assigned partitions via the consumer group); (2) Use multi-threaded processing within a single consumer by dispatching records to a worker thread pool; (3) Increase partition count to allow more consumer parallelism. The first approach is simplest and recommended. The second is useful when processing is CPU-bound but I/O to Kafka is not the bottleneck. Always ensure ordering requirements are maintained.

### Q2: How do you maintain message ordering with parallel processing?

**Answer:**
Route messages by key to dedicated threads using hash-based assignment (e.g., `hash(key) % numWorkers`). Each worker is a single-threaded executor, so messages with the same key are always processed sequentially by the same thread, preserving ordering. Different keys can be processed in parallel across different workers. This pattern provides both parallelism and per-key ordering.

### Q3: What is the KafkaConsumer's threading model?

**Answer:**
`KafkaConsumer` is single-threaded and NOT thread-safe. Only one thread may call `poll()`, `commit()`, `seek()`, etc. at a time. The only thread-safe method is `wakeup()`, which can be called from another thread to interrupt a blocking `poll()` for graceful shutdown. For parallel consumption, use multiple consumer instances (each in its own thread) within the same consumer group, or use a single consumer with a worker thread pool for processing.

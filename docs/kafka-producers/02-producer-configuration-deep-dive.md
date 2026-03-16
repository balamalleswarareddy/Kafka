# Kafka Producer Configuration Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [Producer Configuration Categories](#producer-configuration-categories)
3. [Acknowledgments (acks)](#acknowledgments-acks)
4. [Retries and Delivery Guarantees](#retries-and-delivery-guarantees)
5. [Batching Configuration](#batching-configuration)
6. [Compression](#compression)
7. [Idempotent Producer](#idempotent-producer)
8. [Buffer Memory and Back-pressure](#buffer-memory-and-back-pressure)
9. [Timeouts and Delivery Timeout](#timeouts-and-delivery-timeout)
10. [Security Configuration](#security-configuration)
11. [Spring Boot Configuration](#spring-boot-configuration)
12. [Configuration Profiles](#configuration-profiles)
13. [Common Mistakes](#common-mistakes)
14. [Interview Questions](#interview-questions)

---

## Introduction

The Kafka producer has dozens of configuration parameters that control its behavior. Choosing the right settings is critical for achieving the desired balance between throughput, latency, durability, and ordering guarantees.

### Learning Objectives
- Understand every critical producer configuration parameter
- Know how configurations interact with each other
- Configure producers for different use cases (high throughput, low latency, high durability)
- Avoid common misconfiguration pitfalls

---

## Producer Configuration Categories

```
┌─────────────────────────────────────────────────────────────┐
│           PRODUCER CONFIGURATION CATEGORIES                  │
│                                                              │
│  Durability        │ acks, retries, enable.idempotence       │
│  Throughput        │ batch.size, linger.ms, compression      │
│  Latency           │ linger.ms, acks                         │
│  Ordering          │ max.in.flight, enable.idempotence       │
│  Reliability       │ delivery.timeout.ms, retries            │
│  Memory            │ buffer.memory, max.block.ms             │
│  Network           │ bootstrap.servers, client.dns.lookup    │
│  Security          │ security.protocol, ssl.*, sasl.*        │
│  Serialization     │ key.serializer, value.serializer        │
│  Monitoring        │ metrics.*, interceptor.classes           │
└─────────────────────────────────────────────────────────────┘
```

---

## Acknowledgments (acks)

### The Three acks Modes

```
acks=0 (Fire and Forget):
┌──────────┐         ┌──────────┐
│ Producer │──Send──►│  Broker  │
│          │         │ (Leader) │
│ Continue │         │          │
│ immediately        │  Write?  │  ← May or may not write
└──────────┘         └──────────┘
- Fastest throughput
- No guarantee message was received
- Use for: metrics, logs where loss is acceptable

acks=1 (Leader Acknowledgment):
┌──────────┐         ┌──────────┐
│ Producer │──Send──►│  Broker  │
│          │         │ (Leader) │
│  Wait... │         │  Write   │
│          │◄──ACK───│  to log  │
│ Continue │         │          │
└──────────┘         └──────────┘
- Balanced throughput and durability
- Message confirmed written to leader
- Risk: leader crashes before replication → message lost
- Use for: general purpose messaging

acks=all (or acks=-1) (All ISR Acknowledgment):
┌──────────┐         ┌──────────┐    ┌──────────┐
│ Producer │──Send──►│  Leader  │───►│ Follower │
│          │         │  Write   │    │  Write   │
│  Wait... │         │  to log  │    │  to log  │
│          │         │          │───►│          │
│          │◄──ACK───│ All ISR  │    │          │
│ Continue │         │ confirmed│    │          │
└──────────┘         └──────────┘    └──────────┘
- Strongest durability
- Higher latency (wait for replication)
- Combined with min.insync.replicas for full protection
- Use for: financial data, orders, critical events
```

### acks Configuration

```java
// acks=0: Maximum throughput, no durability
config.put(ProducerConfig.ACKS_CONFIG, "0");

// acks=1: Default balance
config.put(ProducerConfig.ACKS_CONFIG, "1");

// acks=all: Maximum durability
config.put(ProducerConfig.ACKS_CONFIG, "all");
// Always pair with min.insync.replicas=2 on broker/topic
```

---

## Retries and Delivery Guarantees

### Retry Configuration

```
Retry Flow:
┌──────────┐         ┌──────────┐
│ Producer │──Send──►│  Broker  │
│          │         │  FAIL!   │
│          │◄─Error──│          │
│          │         └──────────┘
│ Wait     │ (retry.backoff.ms = 100ms)
│          │         ┌──────────┐
│          │──Retry─►│  Broker  │
│          │         │  FAIL!   │
│          │◄─Error──│          │
│ Wait     │ (retry.backoff.ms = 100ms)
│          │         ┌──────────┐
│          │──Retry─►│  Broker  │
│          │         │ SUCCESS  │
│          │◄──ACK───│          │
└──────────┘         └──────────┘
```

```java
// Retry configuration
config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);  // Infinite retries
config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);       // Wait between retries

// delivery.timeout.ms controls the TOTAL time for retries
config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000); // 2 minutes total

// The producer will keep retrying within the delivery timeout window
// After delivery.timeout.ms, the send fails permanently
```

### Retries and Ordering

```
Problem: Retries can break ordering!

Without idempotence, max.in.flight > 1:
  Batch 1 (msg A) ──► Broker ──► FAIL
  Batch 2 (msg B) ──► Broker ──► SUCCESS
  Batch 1 retry   ──► Broker ──► SUCCESS
  
  Result on broker: B, A (out of order!)

Solution 1: max.in.flight.requests.per.connection=1
  Only one request in flight at a time → strict ordering
  Trade-off: Lower throughput

Solution 2: enable.idempotence=true (RECOMMENDED)
  Producer assigns sequence numbers
  Broker detects and reorders automatically
  Works with max.in.flight up to 5
```

```java
// RECOMMENDED: Idempotent producer with ordering
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
config.put(ProducerConfig.ACKS_CONFIG, "all");                         // Required
config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);          // Required
config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);   // Max with idempotence
```

---

## Batching Configuration

### How Batching Works

```
Producer Batching:
┌──────────────────────────────────────────────────────┐
│                                                       │
│  Application threads send messages:                   │
│  send(msg1) ──┐                                      │
│  send(msg2) ──┤                                      │
│  send(msg3) ──┼──► Accumulator (per partition buffer)│
│  send(msg4) ──┤                                      │
│  send(msg5) ──┘                                      │
│                                                       │
│  Accumulator for Partition 0:                         │
│  ┌────────────────────────────┐                      │
│  │ msg1 │ msg3 │ msg5 │ ... │  Batch buffer         │
│  └────────────────────────────┘                      │
│  Size: growing toward batch.size                      │
│                                                       │
│  Sender thread sends batch when:                      │
│  1. batch.size reached (16384 bytes default)          │
│  2. linger.ms elapsed (0 ms default)                  │
│  3. buffer.memory full (back-pressure)                │
│                                                       │
│  ┌────────────────────────────┐                      │
│  │      Compressed Batch      │──► Network ──► Broker│
│  └────────────────────────────┘                      │
└──────────────────────────────────────────────────────┘
```

### batch.size and linger.ms

```java
// Default: No waiting, send immediately
config.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);    // 16 KB batch
config.put(ProducerConfig.LINGER_MS_CONFIG, 0);         // Send immediately

// High throughput: Wait to fill batches
config.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);    // 64 KB batch
config.put(ProducerConfig.LINGER_MS_CONFIG, 20);        // Wait up to 20ms

// Maximum throughput: Large batches with waiting
config.put(ProducerConfig.BATCH_SIZE_CONFIG, 131072);   // 128 KB batch
config.put(ProducerConfig.LINGER_MS_CONFIG, 100);       // Wait up to 100ms
```

```
Impact of linger.ms:

linger.ms=0 (default):
  msg1 → [send immediately] → low latency, small batch
  msg2 → [send immediately] → more network requests
  
linger.ms=20:
  msg1 ──┐
  msg2 ──┼── wait 20ms ──► [send as batch] → higher throughput
  msg3 ──┘                                    fewer requests
  
Trade-off:
  linger.ms=0:   Latency ~1ms, Throughput: moderate
  linger.ms=5:   Latency ~5ms, Throughput: good
  linger.ms=20:  Latency ~20ms, Throughput: excellent
  linger.ms=100: Latency ~100ms, Throughput: maximum
```

---

## Compression

### Compression Types

```
┌───────────────┬────────────┬────────────┬────────────┐
│ Type          │ Compression│ CPU Usage  │ Speed      │
│               │ Ratio      │            │            │
│──────────────│───────────│───────────│───────────│
│ none          │ 1.0x       │ None       │ N/A        │
│ gzip          │ Best       │ HIGH       │ Slow       │
│ snappy        │ Good       │ LOW        │ Fast       │
│ lz4           │ Good       │ LOW        │ Fastest    │
│ zstd          │ Best       │ MEDIUM     │ Good       │
└───────────────┴────────────┴────────────┴────────────┘

Recommendation:
- Default/General: lz4 (best speed-to-compression ratio)
- Bandwidth limited: zstd (excellent compression, good speed)
- Legacy: snappy (widely supported)
- Maximum compression: gzip (CPU intensive)
```

```java
// Compression configuration
config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

// Compression happens at the batch level:
// Multiple messages are compressed together → better ratio
```

```
Compression Flow:
┌──────────────────────────────────────────────────────┐
│ Producer:                                             │
│ [msg1][msg2][msg3] → Batch → Compress(lz4) → Send   │
│                                                       │
│ Broker:                                               │
│ Receives compressed batch → Stores compressed on disk │
│ (No decompression on broker! Saves CPU and disk)      │
│                                                       │
│ Consumer:                                             │
│ Fetches compressed batch → Decompress → [msg1][msg2]  │
└──────────────────────────────────────────────────────┘
```

---

## Idempotent Producer

### Why Idempotence?

```
Problem: Network error after broker writes message
┌──────────┐         ┌──────────┐
│ Producer │──Send──►│  Broker  │
│          │         │  Writes  │
│          │  ✗ ACK  │  msg OK  │  ← ACK lost in network
│          │  lost   │          │
│          │         └──────────┘
│ Retry!   │         ┌──────────┐
│          │──Send──►│  Broker  │
│          │         │  Writes  │  ← DUPLICATE message!
│          │◄──ACK───│  msg OK  │
└──────────┘         └──────────┘

With Idempotence:
┌──────────┐         ┌──────────┐
│ Producer │──Send──►│  Broker  │
│ PID=1    │  seq=5  │  Writes  │
│          │  ✗ ACK  │  msg OK  │  ← ACK lost
│          │  lost   │          │
│ Retry!   │         └──────────┘
│          │──Send──►│  Broker  │
│ PID=1    │  seq=5  │  Detects │  ← Same PID+seq!
│          │◄──ACK───│  DEDUP!  │  ← No duplicate written
└──────────┘         └──────────┘
```

### How It Works

```
Idempotent Producer Internals:
┌──────────────────────────────────────────────────────┐
│                                                       │
│  Producer ID (PID): Assigned by broker at startup     │
│  Sequence Number: Per-partition, monotonically inc.   │
│                                                       │
│  Producer sends: (PID=42, Partition=0, Seq=5, msg)    │
│                                                       │
│  Broker checks:                                       │
│  - Expected seq for PID 42, Partition 0 = 5           │
│  - Received seq = 5 → ACCEPT (advance to 6)           │
│  - Received seq = 5 again → DUPLICATE (ignore)        │
│  - Received seq = 7 → OUT OF ORDER (error)            │
│                                                       │
│  This guarantees:                                     │
│  - No duplicates for the same PID+Partition+Seq       │
│  - Ordering maintained per partition                  │
│  - Works with max.in.flight up to 5                   │
│                                                       │
└──────────────────────────────────────────────────────┘
```

```java
// Enable idempotence
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
// Automatically sets:
// acks=all
// retries=Integer.MAX_VALUE
// max.in.flight.requests.per.connection=5 (or less)
```

---

## Buffer Memory and Back-pressure

### Buffer Architecture

```
┌──────────────────────────────────────────────────────────┐
│                   PRODUCER MEMORY                         │
│                                                           │
│  buffer.memory = 33554432 (32 MB default)                 │
│  ┌───────────────────────────────────────────────────┐   │
│  │                                                    │   │
│  │  Partition 0 Buffer: [batch1][batch2][batch3]      │   │
│  │  Partition 1 Buffer: [batch1][batch2]              │   │
│  │  Partition 2 Buffer: [batch1]                      │   │
│  │  Free space: ████████████                          │   │
│  │                                                    │   │
│  └───────────────────────────────────────────────────┘   │
│                                                           │
│  When buffer is full:                                     │
│  send() blocks for max.block.ms (60s default)             │
│  If still full after max.block.ms → TimeoutException      │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

```java
config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864);  // 64 MB
config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 60000);      // Block 60s when buffer full
```

---

## Timeouts and Delivery Timeout

```
Timeout Hierarchy:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│  max.block.ms (60s)                                       │
│  └── Time send() blocks waiting for buffer space          │
│      or metadata                                          │
│                                                           │
│  delivery.timeout.ms (120s)                               │
│  └── Total time from send() to delivery confirmation      │
│      Includes: batching + retries + in-flight time        │
│      Must be >= linger.ms + request.timeout.ms            │
│                                                           │
│  request.timeout.ms (30s)                                 │
│  └── Time to wait for a single broker response            │
│                                                           │
│  linger.ms (0)                                            │
│  └── Time to wait for batch to fill                       │
│                                                           │
│  retry.backoff.ms (100ms)                                 │
│  └── Time to wait between retries                         │
│                                                           │
│  Timeline:                                                │
│  |--linger--|--request.timeout--|--backoff--|--retry--|    │
│  |◄──────────── delivery.timeout.ms ────────────────►|    │
│                                                           │
└──────────────────────────────────────────────────────────┘
```

---

## Security Configuration

```java
// SSL Configuration
config.put("security.protocol", "SSL");
config.put("ssl.truststore.location", "/path/to/truststore.jks");
config.put("ssl.truststore.password", truststorePassword);
config.put("ssl.keystore.location", "/path/to/keystore.jks");
config.put("ssl.keystore.password", keystorePassword);
config.put("ssl.key.password", keyPassword);

// SASL/SCRAM Configuration
config.put("security.protocol", "SASL_SSL");
config.put("sasl.mechanism", "SCRAM-SHA-256");
config.put("sasl.jaas.config",
    "org.apache.kafka.common.security.scram.ScramLoginModule required " +
    "username=\"producer-user\" password=\"secret\";");
```

---

## Spring Boot Configuration

```yaml
# application.yml - Comprehensive Producer Configuration
spring:
  kafka:
    bootstrap-servers: broker1:9092,broker2:9092,broker3:9092
    producer:
      acks: all
      retries: 2147483647
      batch-size: 65536          # 64 KB
      buffer-memory: 67108864    # 64 MB
      compression-type: lz4
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        linger.ms: 20
        delivery.timeout.ms: 120000
        request.timeout.ms: 30000
        max.in.flight.requests.per.connection: 5
        enable.idempotence: true
        max.block.ms: 60000
```

---

## Configuration Profiles

### High Throughput Profile

```java
Map<String, Object> config = new HashMap<>();
config.put(ProducerConfig.ACKS_CONFIG, "1");
config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
config.put(ProducerConfig.BATCH_SIZE_CONFIG, 131072);    // 128 KB
config.put(ProducerConfig.LINGER_MS_CONFIG, 50);          // Wait 50ms
config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 134217728); // 128 MB
// Throughput: ~1M messages/sec
```

### Low Latency Profile

```java
Map<String, Object> config = new HashMap<>();
config.put(ProducerConfig.ACKS_CONFIG, "1");
config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
config.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);     // 16 KB
config.put(ProducerConfig.LINGER_MS_CONFIG, 0);           // No waiting
// Latency: < 5ms
```

### High Durability Profile

```java
Map<String, Object> config = new HashMap<>();
config.put(ProducerConfig.ACKS_CONFIG, "all");
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 300000); // 5 min
// Guarantee: No message loss, no duplicates, ordered
```

---

## Common Mistakes

### Mistake 1: Not Enabling Idempotence

```java
// BAD: Default producer (no idempotence)
config.put(ProducerConfig.ACKS_CONFIG, "all");
config.put(ProducerConfig.RETRIES_CONFIG, 3);
// Retries can cause duplicates!

// GOOD: Always enable idempotence for production
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
```

### Mistake 2: Setting delivery.timeout.ms Too Low

```java
// BAD: Timeout shorter than retry window
config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5000);
config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
// delivery.timeout < request.timeout → immediate failure!

// GOOD: delivery.timeout >> request.timeout + linger
config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
config.put(ProducerConfig.LINGER_MS_CONFIG, 20);
```

### Mistake 3: Ignoring send() Errors

```java
// BAD: Fire and forget without error handling
kafkaTemplate.send("topic", "key", "value");

// GOOD: Handle errors
kafkaTemplate.send("topic", "key", "value")
    .whenComplete((result, ex) -> {
        if (ex != null) {
            log.error("Send failed", ex);
            // Retry, dead letter, alert
        }
    });
```

---

## Interview Questions

### Q1: What is the relationship between acks, retries, and enable.idempotence?

**Answer:**
These three settings work together for delivery guarantees. `acks=all` ensures the message is written to all ISR replicas. `retries` handles transient failures by re-sending. `enable.idempotence=true` prevents duplicates from retries by using producer ID and sequence numbers. When idempotence is enabled, it implicitly requires `acks=all` and `retries=MAX_VALUE`. Together, they provide exactly-once semantics for a single producer session.

### Q2: Explain the trade-off between batch.size and linger.ms.

**Answer:**
`batch.size` sets the maximum batch size in bytes. `linger.ms` sets the maximum time to wait for the batch to fill. With `linger.ms=0` (default), batches are sent immediately even if small, minimizing latency but increasing network requests. Increasing `linger.ms` allows more messages to accumulate in a batch, improving throughput through better compression ratios and fewer network requests, but adding latency equal to the linger time. The optimal setting depends on the use case: real-time systems want low linger, batch-processing systems want higher linger.

### Q3: What happens when the producer buffer is full?

**Answer:**
When `buffer.memory` is exhausted, the `send()` method blocks for up to `max.block.ms` (default 60s), waiting for space to free up (as the sender thread transmits batches to brokers). If space doesn't become available within `max.block.ms`, a `TimeoutException` is thrown. This is Kafka's back-pressure mechanism. To handle this, you can increase `buffer.memory`, reduce message production rate, or catch the exception and implement application-level back-pressure.

### Q4: Which compression algorithm should you choose and why?

**Answer:**
- **lz4**: Best general-purpose choice—fast compression/decompression with good compression ratio. Recommended default.
- **zstd**: Better compression ratio than lz4 with moderate CPU cost. Best when bandwidth is expensive.
- **snappy**: Similar to lz4 but slightly older. Good compatibility.
- **gzip**: Best compression ratio but high CPU cost. Use only when storage/bandwidth is critical and CPU is plentiful.
- **none**: No CPU overhead, but wastes bandwidth and storage.
Compression happens at the batch level, so larger batches yield better compression ratios.

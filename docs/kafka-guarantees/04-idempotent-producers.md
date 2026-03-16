# Idempotent Producers in Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Why Idempotent Producers](#why-idempotent)
3. [How Idempotence Works](#how-it-works)
4. [Producer ID and Sequence Numbers](#pid-and-sequence)
5. [Configuration](#configuration)
6. [Limitations](#limitations)
7. [Spring Boot Implementation](#spring-boot)
8. [Common Mistakes](#common-mistakes)
9. [Interview Questions](#interview-questions)

---

## Introduction

Idempotent producers ensure that retried messages are not written as duplicates to Kafka, providing exactly-once delivery from producer to broker.

---

## Why Idempotent Producers

```
The Duplicate Problem:

Without idempotence:
  Producer sends msg (seq=?) ──► Broker writes msg ──► ACK
                                                         │
                                                    ✗ ACK lost
                                                         │
  Producer retries msg ────────► Broker writes AGAIN ──► ACK
  
  Result: TWO copies of the same message in partition!

With idempotence:
  Producer sends msg (PID=1, seq=5) ──► Broker writes msg ──► ACK
                                                                  │
                                                             ✗ ACK lost
                                                                  │
  Producer retries (PID=1, seq=5) ────► Broker: "seq=5 already    │
                                         written, dedup!" ──► ACK  │
  
  Result: ONE copy of the message (duplicate rejected)
```

---

## How Idempotence Works

```
Idempotent Producer Internals:

1. Producer Initialization:
   Producer → Broker: "InitProducerId request"
   Broker → Producer: "PID=42, Epoch=0"

2. Message Production:
   Each message batch gets: (PID, Epoch, Sequence Number)
   Sequence is per-partition, starts at 0, increments by batch size

3. Broker Validation:
   For each (PID, Partition):
     if seq == expected → ACCEPT, advance expected
     if seq < expected  → DUPLICATE, return success (dedup)
     if seq > expected  → OUT_OF_ORDER_SEQUENCE error

Broker Sequence Tracking:
┌──────────────────────────────────────────────┐
│ PID=42, Partition 0: expectedSeq=10          │
│ PID=42, Partition 1: expectedSeq=7           │
│ PID=42, Partition 2: expectedSeq=15          │
│ PID=43, Partition 0: expectedSeq=3           │
└──────────────────────────────────────────────┘
```

### Epoch for Fencing

```
Producer Epoch prevents zombie producers:

Scenario: Producer crashes and restarts
  Old producer: PID=42, Epoch=0 (zombie, still has network connection)
  New producer: PID=42, Epoch=1 (new instance)
  
  Old producer tries to send: PID=42, Epoch=0
  Broker: "Epoch 0 < current epoch 1 → FENCED!"
  Old producer gets ProducerFencedException → shuts down
  
  Only the new producer (Epoch=1) can write.
```

---

## Configuration

```java
// Minimal configuration - just one setting!
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

// Implicitly sets:
// acks = "all"
// retries = Integer.MAX_VALUE
// max.in.flight.requests.per.connection = 5 (or less)

// You should NOT override these to weaker values:
// acks = "1"        → ERROR (must be "all")
// retries = 0       → ERROR (must be > 0)
// max.in.flight > 5 → ERROR (must be <= 5)
```

```yaml
# Spring Boot
spring:
  kafka:
    producer:
      properties:
        enable.idempotence: true
      acks: all
```

---

## Limitations

```
Idempotent Producer Limitations:
┌──────────────────────────────────────────────────────────┐
│                                                           │
│ 1. Per-session only                                       │
│    - PID changes on producer restart                      │
│    - No cross-session dedup (use transactions for that)   │
│                                                           │
│ 2. Per-partition only                                     │
│    - Dedup is per (PID, partition) pair                    │
│    - No cross-partition dedup                             │
│                                                           │
│ 3. Sequence window limited                                │
│    - Broker keeps last 5 batch sequences in memory        │
│    - Very old duplicates may not be detected              │
│                                                           │
│ 4. max.in.flight.requests <= 5                            │
│    - Required for sequence ordering                       │
│    - Slightly lower throughput than unlimited              │
│                                                           │
│ 5. Requires acks=all                                      │
│    - Higher latency than acks=1                           │
│    - But necessary for correctness                        │
│                                                           │
└──────────────────────────────────────────────────────────┘

Despite limitations: ALWAYS enable idempotence in production.
The overhead is negligible (~1-3%) and the safety is significant.
```

---

## Spring Boot Implementation

```java
@Configuration
public class IdempotentProducerConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}

@Service
public class IdempotentSender {
    
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public void sendIdempotent(String topic, String key, Object value) {
        // Just send normally - idempotence is transparent
        kafkaTemplate.send(topic, key, value)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Send failed (all retries exhausted)", ex);
                }
            });
    }
}
```

---

## Common Mistakes

### Mistake 1: Disabling Idempotence in Production

```java
// BAD: No idempotence (duplicates possible on retry)
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
config.put(ProducerConfig.RETRIES_CONFIG, 3);

// GOOD: Always enable idempotence
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
```

### Mistake 2: Incompatible Configuration

```java
// BAD: Idempotence requires acks=all
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
config.put(ProducerConfig.ACKS_CONFIG, "1"); // ERROR!

// GOOD: Compatible settings
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
config.put(ProducerConfig.ACKS_CONFIG, "all");
```

---

## Interview Questions

### Q1: How does the idempotent producer prevent duplicates?

**Answer:**
Each producer is assigned a unique Producer ID (PID) and Epoch by the broker. Every record batch sent to a partition includes the PID and a monotonically increasing sequence number. The broker tracks the expected sequence number per (PID, partition). If it receives a batch with a sequence it's already seen, it returns success but doesn't write the duplicate. If it receives an out-of-order sequence, it returns an error. This handles the case where the broker writes a message but the ACK is lost — the retry is detected as a duplicate.

### Q2: What are the limitations of idempotent producers?

**Answer:**
(1) **Per-session**: PID changes on restart, so cross-session duplicates aren't detected (use transactions); (2) **Per-partition**: No cross-partition dedup; (3) **Requires acks=all**: Higher latency than acks=1; (4) **max.in.flight <= 5**: Slight throughput limitation; (5) **Finite sequence window**: Broker only tracks last 5 sequences. Despite these, the overhead is negligible and idempotence should always be enabled in production.

### Q3: What is the Producer Epoch and why does it matter?

**Answer:**
The Epoch is a monotonically increasing number associated with a PID. When a producer with the same `transactional.id` restarts, it gets the same PID but a higher Epoch. The broker uses the Epoch to fence (reject) writes from old producer instances ("zombies"). If an old producer with Epoch=0 tries to write while a new producer with Epoch=1 exists, the old producer gets `ProducerFencedException` and must shut down. This prevents duplicate writes from zombie producers that survived after a crash.

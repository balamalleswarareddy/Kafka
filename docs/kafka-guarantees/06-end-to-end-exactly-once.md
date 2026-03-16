# End-to-End Exactly-Once Processing

## Table of Contents
1. [Introduction](#introduction)
2. [End-to-End EOS Architecture](#architecture)
3. [Kafka-to-Kafka EOS](#kafka-to-kafka)
4. [Kafka-to-Database EOS](#kafka-to-database)
5. [Database-to-Kafka EOS (Outbox)](#database-to-kafka)
6. [Full Pipeline EOS](#full-pipeline)
7. [Spring Boot Implementation](#spring-boot)
8. [Testing EOS](#testing)
9. [Common Mistakes](#common-mistakes)
10. [Interview Questions](#interview-questions)

---

## Introduction

End-to-end exactly-once processing ensures that data flows through an entire pipeline without loss or duplication. This requires careful coordination between every component in the pipeline.

---

## End-to-End EOS Architecture

```
Full E2E Exactly-Once Pipeline:

┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│  Source   │───►│  Kafka   │───►│ Processor│───►│   Sink   │
│  System   │    │          │    │          │    │  System   │
└──────────┘    └──────────┘    └──────────┘    └──────────┘
                                                      
Each hop needs EOS:
  Source → Kafka:    Idempotent producer OR Outbox + CDC
  Kafka → Kafka:    Transactions (read-process-write)  
  Kafka → Sink:     Idempotent consumer OR offset-in-DB
  
If ANY hop breaks EOS, the entire pipeline loses EOS.
```

---

## Kafka-to-Kafka EOS

```java
// Using Kafka Streams (simplest)
Properties props = new Properties();
props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, 
    StreamsConfig.EXACTLY_ONCE_V2);

StreamsBuilder builder = new StreamsBuilder();
builder.stream("input-orders")
    .mapValues(order -> enrichOrder(order))
    .filter((key, order) -> order.getAmount() > 0)
    .to("enriched-orders");

// OR using transactional producer/consumer
@KafkaListener(topics = "input", containerFactory = "txFactory")
@Transactional("kafkaTxManager")
public void process(ConsumerRecord<String, Order> record) {
    Order enriched = enrichOrder(record.value());
    kafkaTemplate.send("output", record.key(), enriched);
    // Input offset + output message committed atomically
}
```

---

## Kafka-to-Database EOS

```java
// Pattern: Atomic offset + data storage in same DB transaction
@Service
public class KafkaToDatabaseEOS {

    @Autowired
    private JdbcTemplate jdbc;
    
    @Autowired
    private Consumer<String, Order> consumer;

    @Transactional  // Database transaction
    public void processRecord(ConsumerRecord<String, Order> record) {
        // 1. Check for duplicate (idempotency)
        String offsetKey = record.topic() + ":" + record.partition();
        Long lastOffset = getLastProcessedOffset(offsetKey);
        
        if (lastOffset != null && record.offset() <= lastOffset) {
            log.info("Duplicate detected, skipping offset {}", record.offset());
            return;
        }
        
        // 2. Process and save data
        Order order = record.value();
        jdbc.update("INSERT INTO orders (id, data, amount) VALUES (?, ?, ?)",
            order.getId(), order.toJson(), order.getAmount());
        
        // 3. Save offset (SAME transaction)
        jdbc.update("""
            INSERT INTO kafka_offsets (topic_partition, last_offset) 
            VALUES (?, ?)
            ON CONFLICT (topic_partition) DO UPDATE SET last_offset = ?
            """, offsetKey, record.offset(), record.offset());
        
        // Both commit or both rollback → exactly-once
    }
    
    private Long getLastProcessedOffset(String topicPartition) {
        try {
            return jdbc.queryForObject(
                "SELECT last_offset FROM kafka_offsets WHERE topic_partition = ?",
                Long.class, topicPartition);
        } catch (EmptyResultDataAccessException e) {
            return null;
        }
    }
}
```

---

## Database-to-Kafka EOS (Outbox)

```java
// Outbox pattern: Database → Kafka exactly-once

// Step 1: Business operation + outbox in same DB transaction
@Service
public class OrderService {
    
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        Order order = new Order(request);
        orderRepository.save(order);
        
        // Write to outbox in SAME transaction
        outboxRepository.save(OutboxEvent.builder()
            .aggregateId(order.getId())
            .aggregateType("Order")
            .eventType("OrderCreated")
            .payload(toJson(order))
            .build());
        
        return order;
    }
}

// Step 2: Outbox relay publishes to Kafka
@Component
public class OutboxRelay {
    
    @Scheduled(fixedDelay = 100)  // Poll every 100ms
    @Transactional
    public void publishOutbox() {
        List<OutboxEvent> events = outboxRepository
            .findByPublishedFalseOrderByCreatedAtAsc();
        
        for (OutboxEvent event : events) {
            try {
                kafkaTemplate.send(
                    "orders", 
                    event.getAggregateId(), 
                    event.getPayload()
                ).get();  // Synchronous for correctness
                
                event.setPublished(true);
                outboxRepository.save(event);
            } catch (Exception e) {
                log.error("Failed to publish outbox event {}", 
                    event.getId(), e);
                break;  // Stop on first failure to maintain order
            }
        }
    }
}

// Alternative: Use Debezium CDC to read outbox table
// No polling needed - CDC captures DB changes in real-time
```

---

## Full Pipeline EOS

```
Complete E2E Pipeline:

Web API                    Database                  Kafka
  │                          │                         │
  │── POST /orders ─────────►│                         │
  │                          │── Save Order            │
  │                          │── Save to Outbox        │
  │                          │   (same transaction)    │
  │◄─ 200 OK ───────────────│                         │
  │                          │                         │
  │                    Outbox Relay:                    │
  │                          │── Read outbox ─────────►│ orders topic
  │                          │── Mark published        │
  │                          │                         │
  │              Kafka Streams (EOS):                   │
  │                          │               orders ──►│ enriched-orders
  │                          │               (tx)      │
  │                          │                         │
  │              Consumer (offset-in-DB):               │
  │                          │◄─ Read enriched ────────│
  │                          │── Save to analytics DB  │
  │                          │── Save offset           │
  │                          │   (same transaction)    │
  
  Every hop maintains exactly-once!
```

---

## Spring Boot Implementation

```java
// Complete E2E EOS Spring Boot setup

// Outbox Entity
@Entity
@Table(name = "outbox_events")
public class OutboxEvent {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;
    private String aggregateId;
    private String aggregateType;
    private String eventType;
    @Column(columnDefinition = "TEXT")
    private String payload;
    private boolean published = false;
    private Instant createdAt = Instant.now();
}

// Offset Store Entity
@Entity
@Table(name = "kafka_offsets")
public class KafkaOffset {
    @Id
    private String topicPartition;
    private Long lastOffset;
    private Instant updatedAt;
}

// Consumer with DB-stored offsets
@Component
public class EOSConsumer implements ConsumerSeekAware {
    
    @Autowired
    private KafkaOffsetRepository offsetRepo;
    
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                                      ConsumerSeekCallback callback) {
        // Seek to stored offsets on assignment
        assignments.keySet().forEach(tp -> {
            String key = tp.topic() + ":" + tp.partition();
            offsetRepo.findById(key).ifPresent(offset ->
                callback.seek(tp.topic(), tp.partition(), offset.getLastOffset() + 1));
        });
    }
    
    @KafkaListener(topics = "enriched-orders", groupId = "analytics")
    @Transactional
    public void process(ConsumerRecord<String, Order> record) {
        String offsetKey = record.topic() + ":" + record.partition();
        
        // Idempotency check
        Optional<KafkaOffset> existing = offsetRepo.findById(offsetKey);
        if (existing.isPresent() && record.offset() <= existing.get().getLastOffset()) {
            return;
        }
        
        // Process
        analyticsRepository.save(toAnalytics(record.value()));
        
        // Store offset
        offsetRepo.save(new KafkaOffset(offsetKey, record.offset(), Instant.now()));
    }
}
```

---

## Testing EOS

```java
@SpringBootTest
@EmbeddedKafka(topics = {"input", "output"})
class EOSIntegrationTest {
    
    @Autowired
    private KafkaTemplate<String, Object> template;
    
    @Test
    void shouldProcessExactlyOnce() throws Exception {
        // Send message
        template.send("input", "key", new Order("ORD-1", 100)).get();
        
        // Verify exactly one output
        Consumer<String, Object> consumer = createConsumer("read_committed");
        consumer.subscribe(List.of("output"));
        
        ConsumerRecords<String, Object> records = 
            KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
        
        assertThat(records.count()).isEqualTo(1);
        
        // Send same message again (simulate duplicate)
        template.send("input", "key", new Order("ORD-1", 100)).get();
        
        // Verify still only one processed (idempotency)
        long count = orderRepository.count();
        assertThat(count).isEqualTo(1);
    }
}
```

---

## Common Mistakes

### Mistake 1: Forgetting Database-Side Idempotency

```java
// BAD: No dedup on DB side
@Transactional
public void process(Order order) {
    orderRepository.save(order);
    offsetRepository.save(offset);
}
// If Kafka redelivers: duplicate in DB!

// GOOD: Upsert or check-before-insert
@Transactional
public void process(ConsumerRecord<String, Order> record) {
    if (alreadyProcessed(record.offset())) return;
    orderRepository.save(order);  // Use UPSERT
    offsetRepository.save(offset);
}
```

---

## Interview Questions

### Q1: How do you implement end-to-end exactly-once in a full pipeline?

**Answer:**
Each hop requires its own EOS mechanism: (1) **Database → Kafka**: Outbox pattern (write event to DB table in same transaction as business data, relay to Kafka); (2) **Kafka → Kafka**: Transactional producer with read-committed consumer, or Kafka Streams with `exactly_once_v2`; (3) **Kafka → Database**: Store consumer offset in the same database transaction as the processed data, seek to stored offset on startup. Each component maintains atomicity, and the chain preserves end-to-end exactly-once.

### Q2: Why is the Outbox pattern preferred over direct Kafka publishing from business logic?

**Answer:**
Direct publishing creates a dual-write problem: if the database commit succeeds but Kafka send fails (or vice versa), the systems become inconsistent. The Outbox pattern solves this by writing both the business data and the event to the same database in a single ACID transaction. A separate relay process reads the outbox and publishes to Kafka. If the relay fails, it retries from the last published event. This guarantees that every database change produces exactly one Kafka event, eventually.

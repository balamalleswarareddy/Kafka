# Testcontainers for Kafka Testing

## Table of Contents
1. [Introduction](#introduction)
2. [What is Testcontainers?](#what-is-testcontainers)
3. [Setup](#setup)
4. [Basic Kafka Container](#basic-kafka-container)
5. [Kafka + Schema Registry](#kafka-with-schema-registry)
6. [Complete Integration Test](#complete-integration-test)
7. [Testing Multi-Broker Scenarios](#multi-broker)
8. [Testing with Real Databases](#with-databases)
9. [Performance Considerations](#performance)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Testcontainers provides real Docker containers for integration testing. For Kafka, this means testing against an actual Kafka broker — not an in-memory approximation. This gives you the highest confidence that your code will work in production.

---

## What is Testcontainers?

```
Testcontainers Architecture:

┌──────────────────────────────────────────────────┐
│  Test JVM                                        │
│                                                  │
│  ┌─────────────┐                                 │
│  │ Test Class  │                                 │
│  └──────┬──────┘                                 │
│         │                                        │
│         │ Docker API                             │
│         ▼                                        │
│  ┌─────────────────────────────────────────────┐ │
│  │ Docker Host                                 │ │
│  │                                             │ │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  │ │
│  │  │  Kafka   │  │ Schema   │  │ Postgres │  │ │
│  │  │ Container│  │ Registry │  │ Container│  │ │
│  │  │ :9093    │  │ :8081    │  │ :5432    │  │ │
│  │  └──────────┘  └──────────┘  └──────────┘  │ │
│  │                                             │ │
│  └─────────────────────────────────────────────┘ │
│                                                  │
└──────────────────────────────────────────────────┘

Lifecycle:
  @BeforeAll: Start containers (10-15 seconds)
  Test 1: Use real Kafka
  Test 2: Use real Kafka
  Test N: Use real Kafka
  @AfterAll: Stop and remove containers
```

---

## Setup

### Maven Dependencies

```xml
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>testcontainers</artifactId>
    <version>1.19.7</version>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>kafka</artifactId>
    <version>1.19.7</version>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>junit-jupiter</artifactId>
    <version>1.19.7</version>
    <scope>test</scope>
</dependency>
```

---

## Basic Kafka Container

```java
@SpringBootTest
@Testcontainers
class KafkaIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
        .withKraft(); // Use KRaft mode (no Zookeeper)

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers",
            kafka::getBootstrapServers);
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void shouldSendAndReceiveMessage() throws Exception {
        // Create topic
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                new NewTopic("test-topic", 3, (short) 1))).all().get();
        }

        // Produce
        kafkaTemplate.send("test-topic", "key-1", "Hello Kafka").get();

        // Consume and verify
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer =
                new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("test-topic"));

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(100));
                assertThat(records.count()).isGreaterThan(0);
                assertThat(records.iterator().next().value())
                    .isEqualTo("Hello Kafka");
            });
        }
    }
}
```

---

## Kafka + Schema Registry

```java
@SpringBootTest
@Testcontainers
class AvroIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
        .withKraft();

    @Container
    static GenericContainer<?> schemaRegistry = new GenericContainer<>(
        DockerImageName.parse("confluentinc/cp-schema-registry:7.6.0"))
        .withNetwork(kafka.getNetwork())
        .withExposedPorts(8081)
        .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
            "PLAINTEXT://" + kafka.getNetworkAliases().get(0) + ":9092")
        .dependsOn(kafka);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers",
            kafka::getBootstrapServers);
        registry.add("spring.kafka.properties.schema.registry.url",
            () -> "http://" + schemaRegistry.getHost() + ":" +
                  schemaRegistry.getMappedPort(8081));
    }

    @Test
    void shouldSerializeAndDeserializeAvro() {
        // Test Avro serialization with real Schema Registry
        // ...
    }
}
```

### Using Docker Compose

```java
@SpringBootTest
@Testcontainers
class DockerComposeKafkaTest {

    @Container
    static DockerComposeContainer<?> environment =
        new DockerComposeContainer<>(new File("src/test/resources/docker-compose-test.yml"))
            .withExposedService("kafka", 9092,
                Wait.forListeningPort().withStartupTimeout(Duration.ofSeconds(60)))
            .withExposedService("schema-registry", 8081,
                Wait.forHttp("/subjects").forStatusCode(200));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        String kafkaHost = environment.getServiceHost("kafka", 9092);
        int kafkaPort = environment.getServicePort("kafka", 9092);
        registry.add("spring.kafka.bootstrap-servers",
            () -> kafkaHost + ":" + kafkaPort);

        String srHost = environment.getServiceHost("schema-registry", 8081);
        int srPort = environment.getServicePort("schema-registry", 8081);
        registry.add("spring.kafka.properties.schema.registry.url",
            () -> "http://" + srHost + ":" + srPort);
    }
}
```

---

## Complete Integration Test

```java
@SpringBootTest
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OrderFlowIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
        .withKraft();

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers",
            kafka::getBootstrapServers);
        registry.add("spring.kafka.consumer.auto-offset-reset",
            () -> "earliest");
    }

    @Autowired private OrderService orderService;
    @Autowired private OrderRepository orderRepository;
    @Autowired private PaymentRepository paymentRepository;

    @Test
    @Order(1)
    void shouldCreateOrderAndPublishEvent() {
        // When
        CreateOrderRequest request = new CreateOrderRequest(
            "cust-integration-1",
            List.of(new OrderItem("prod-1", 2, BigDecimal.TEN)),
            "USD");

        OrderResponse response = orderService.createOrder(request);

        // Then — order saved in DB
        assertThat(response.orderId()).isNotNull();
        assertThat(orderRepository.findById(response.orderId()))
            .isPresent()
            .get()
            .extracting(Order::getStatus)
            .isEqualTo(OrderStatus.PENDING);
    }

    @Test
    @Order(2)
    void shouldProcessPaymentAfterOrderCreated() {
        // Given — create an order (triggers event)
        CreateOrderRequest request = new CreateOrderRequest(
            "cust-integration-2",
            List.of(new OrderItem("prod-1", 1, BigDecimal.valueOf(99.99))),
            "USD");
        OrderResponse response = orderService.createOrder(request);

        // Then — payment should be created asynchronously
        await().atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofMillis(500))
            .untilAsserted(() -> {
                Optional<Payment> payment = paymentRepository
                    .findByOrderId(response.orderId());
                assertThat(payment).isPresent();
                assertThat(payment.get().getStatus())
                    .isEqualTo(PaymentStatus.RESERVED);
                assertThat(payment.get().getAmount())
                    .isEqualByComparingTo(BigDecimal.valueOf(99.99));
            });
    }

    @Test
    @Order(3)
    void shouldHandleConcurrentOrders() throws Exception {
        // When — create 10 orders concurrently
        ExecutorService executor = Executors.newFixedThreadPool(10);
        List<Future<OrderResponse>> futures = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            int index = i;
            futures.add(executor.submit(() ->
                orderService.createOrder(new CreateOrderRequest(
                    "cust-concurrent-" + index,
                    List.of(new OrderItem("prod-" + index, 1,
                        BigDecimal.TEN)),
                    "USD"))));
        }

        List<String> orderIds = futures.stream()
            .map(f -> {
                try { return f.get().orderId(); }
                catch (Exception e) { throw new RuntimeException(e); }
            })
            .toList();

        // Then — all orders created and events processed
        await().atMost(Duration.ofSeconds(30))
            .untilAsserted(() -> {
                for (String orderId : orderIds) {
                    assertThat(paymentRepository.findByOrderId(orderId))
                        .isPresent();
                }
            });

        executor.shutdown();
    }
}
```

---

## Performance Considerations

```
Testcontainers Startup Times:

┌──────────────────────────────┬──────────────┐
│ Container                    │ Startup Time │
├──────────────────────────────┼──────────────┤
│ Kafka (KRaft)                │ ~8-12 sec    │
│ Kafka + Schema Registry      │ ~15-20 sec   │
│ Kafka + SR + Postgres        │ ~20-25 sec   │
│ Full Docker Compose          │ ~25-40 sec   │
└──────────────────────────────┴──────────────┘

Optimization Strategies:
  1. Reuse containers across test classes (@Container static)
  2. Use Testcontainers reuse feature (tc.reuse.enable=true)
  3. Parallel test execution with shared containers
  4. Singleton container pattern for the entire test suite
```

### Singleton Container Pattern

```java
// Shared across ALL test classes — container starts ONCE
public abstract class AbstractKafkaIntegrationTest {

    static final KafkaContainer KAFKA;

    static {
        KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withKraft()
            .withReuse(true); // Reuse across test runs

        KAFKA.start();
    }

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers",
            KAFKA::getBootstrapServers);
    }
}

// Each test class extends the shared base
class OrderTest extends AbstractKafkaIntegrationTest {
    // Container is already running, no startup delay
}

class PaymentTest extends AbstractKafkaIntegrationTest {
    // Same container reused
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Starting container per test method | Very slow tests | Use `static` container or singleton |
| Not using `@DynamicPropertySource` | Wrong broker address | Always inject container properties |
| Forgetting Docker in CI | Tests fail in CI | Ensure Docker is available (DinD or socket) |
| Not waiting for container readiness | Connection errors | Use `Wait.forListeningPort()` |
| Too many containers in one test | Slow, resource-heavy | Use Singleton pattern or compose |
| Not cleaning up test data | Test interference | Unique topics/groups per test |

---

## Best Practices

1. **Singleton container pattern** for test suite — start containers once.
2. **Use `@DynamicPropertySource`** to inject container addresses.
3. **KRaft mode** (`withKraft()`) — faster startup, no Zookeeper needed.
4. **Enable container reuse** for local development (`tc.reuse.enable=true`).
5. **Use Awaitility** for async assertions — never `Thread.sleep()`.
6. **Test realistic scenarios** — multi-partition, concurrent consumers.
7. **Keep integration tests focused** — one flow per test class.
8. **Run in CI with Docker-in-Docker** or Docker socket mounting.

---

## Interview Questions

### Q1: What's the advantage of Testcontainers over @EmbeddedKafka?

**Answer**: Testcontainers runs a real Kafka broker in Docker, providing production-like behavior. It supports multi-broker clusters, Schema Registry, authentication, and SSL — features that @EmbeddedKafka doesn't fully replicate. The trade-off is startup time (~10s vs ~2s) and Docker dependency. Use Testcontainers for integration tests that need realistic behavior, and @EmbeddedKafka for fast component tests.

### Q2: How do you optimize Testcontainers startup time in a large test suite?

**Answer**: (1) Use the Singleton Container pattern — start containers once for the entire suite in a static initializer. (2) Enable container reuse with `withReuse(true)` and `tc.reuse.enable=true` in `~/.testcontainers.properties`. (3) Use KRaft mode to eliminate Zookeeper. (4) Run independent test classes in parallel. (5) Use Docker Compose for complex setups — one start for all services.

### Q3: How do you handle Testcontainers in CI/CD pipelines?

**Answer**: Ensure Docker is available in CI: (1) Most CI providers (GitHub Actions, GitLab CI) support Docker natively or via Docker-in-Docker (DinD). (2) Mount the Docker socket if running in containerized CI. (3) Use Testcontainers Cloud for environments without Docker. (4) Set appropriate timeouts — container pulls can be slow on first run. (5) Cache Docker images between CI runs.

---

*Next: [04-producer-testing.md](./04-producer-testing.md) - Testing Kafka Producers*

# Integration Testing Patterns for Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Integration Test Architecture](#architecture)
3. [End-to-End Flow Testing](#e2e-flow-testing)
4. [Multi-Service Integration Tests](#multi-service-testing)
5. [Testing with Real Databases](#with-databases)
6. [Contract Testing](#contract-testing)
7. [Performance Testing Basics](#performance-testing)
8. [Test Data Management](#test-data)
9. [CI/CD Pipeline Integration](#cicd)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Integration tests verify that multiple components work together correctly — producer to consumer, consumer to database, service to service through Kafka. This chapter covers patterns for reliable, maintainable integration tests.

---

## Integration Test Architecture

```
Integration Test Layers:

Layer 1: Single-Service Integration
┌──────────────────────────────────────────────┐
│  Test → Producer → Kafka → Consumer → DB     │
│  (All within one Spring Boot app)            │
│  Tools: @EmbeddedKafka + H2/Testcontainers  │
└──────────────────────────────────────────────┘

Layer 2: Multi-Service Integration
┌──────────────────────────────────────────────┐
│  Test → Service A → Kafka → Service B → DB   │
│  (Multiple services with shared Kafka)       │
│  Tools: Testcontainers + Docker Compose      │
└──────────────────────────────────────────────┘

Layer 3: Full E2E
┌──────────────────────────────────────────────┐
│  HTTP Client → API → Producer → Kafka →      │
│  Consumer → DB → Verify via API              │
│  Tools: Testcontainers + REST Assured        │
└──────────────────────────────────────────────┘
```

---

## End-to-End Flow Testing

```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class OrderFlowE2ETest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
        .withKraft();

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(
        "postgres:16")
        .withDatabaseName("testdb")
        .withUsername("test")
        .withPassword("test");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers",
            kafka::getBootstrapServers);
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private PaymentRepository paymentRepository;

    @Test
    void shouldProcessCompleteOrderFlow() {
        // Step 1: Create order via REST API
        CreateOrderRequest request = new CreateOrderRequest(
            "cust-e2e-1",
            List.of(new OrderItemDTO("prod-1", 2, BigDecimal.TEN)),
            "USD");

        ResponseEntity<OrderResponse> response = restTemplate.postForEntity(
            "/api/orders", request, OrderResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        String orderId = response.getBody().orderId();

        // Step 2: Verify order in database
        await().atMost(Duration.ofSeconds(5))
            .untilAsserted(() -> {
                Optional<Order> order = orderRepository.findById(orderId);
                assertThat(order).isPresent();
                assertThat(order.get().getStatus())
                    .isEqualTo(OrderStatus.PENDING);
            });

        // Step 3: Wait for async Kafka processing (payment reservation)
        await().atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofMillis(500))
            .untilAsserted(() -> {
                Optional<Payment> payment =
                    paymentRepository.findByOrderId(orderId);
                assertThat(payment).isPresent();
                assertThat(payment.get().getStatus())
                    .isEqualTo(PaymentStatus.RESERVED);
            });

        // Step 4: Verify order status updated
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> {
                ResponseEntity<OrderResponse> orderResponse =
                    restTemplate.getForEntity(
                        "/api/orders/" + orderId, OrderResponse.class);
                assertThat(orderResponse.getBody().status())
                    .isEqualTo("CONFIRMED");
            });
    }

    @Test
    void shouldHandleOrderCancellation() {
        // Create and then cancel an order
        CreateOrderRequest request = new CreateOrderRequest(
            "cust-cancel-1",
            List.of(new OrderItemDTO("prod-1", 1, BigDecimal.valueOf(50))),
            "USD");

        ResponseEntity<OrderResponse> createResponse =
            restTemplate.postForEntity("/api/orders", request,
                OrderResponse.class);
        String orderId = createResponse.getBody().orderId();

        // Wait for payment to be reserved
        await().atMost(Duration.ofSeconds(15))
            .until(() -> paymentRepository.findByOrderId(orderId)
                .map(p -> p.getStatus() == PaymentStatus.RESERVED)
                .orElse(false));

        // Cancel the order
        restTemplate.delete("/api/orders/" + orderId);

        // Verify payment refunded (via Kafka compensation)
        await().atMost(Duration.ofSeconds(15))
            .untilAsserted(() -> {
                Payment payment = paymentRepository
                    .findByOrderId(orderId).orElseThrow();
                assertThat(payment.getStatus())
                    .isEqualTo(PaymentStatus.REFUNDED);
            });
    }
}
```

---

## Contract Testing

```
Contract Testing with Kafka:

Producer (Order Service) publishes OrderCreatedEvent
Consumer (Payment Service) expects OrderCreatedEvent

Contract defines:
  - Event schema (Avro/JSON Schema)
  - Required fields
  - Field types and constraints
  - Compatibility rules

┌──────────────┐       Contract        ┌──────────────┐
│   Producer   │◄─────────────────────►│   Consumer   │
│ (Order Svc)  │  Schema Registry      │ (Payment Svc)│
└──────────────┘  enforces contract    └──────────────┘
```

### Schema Compatibility Test

```java
@Test
void shouldBeBackwardCompatible() throws Exception {
    // Load the current schema
    String currentSchema = Files.readString(
        Path.of("src/main/avro/order-created-event.avsc"));

    // Load the proposed new schema
    String newSchema = Files.readString(
        Path.of("src/main/avro/order-created-event-v2.avsc"));

    Schema current = new Schema.Parser().parse(currentSchema);
    Schema proposed = new Schema.Parser().parse(newSchema);

    // Verify backward compatibility
    SchemaCompatibility.SchemaPairCompatibility compatibility =
        SchemaCompatibility.checkReaderWriterCompatibility(
            proposed, current); // Can new reader read old data?

    assertThat(compatibility.getType())
        .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE);
}

@Test
void shouldBeForwardCompatible() throws Exception {
    Schema current = new Schema.Parser().parse(
        Files.readString(Path.of("src/main/avro/order-created-event.avsc")));
    Schema proposed = new Schema.Parser().parse(
        Files.readString(Path.of("src/main/avro/order-created-event-v2.avsc")));

    SchemaCompatibility.SchemaPairCompatibility compatibility =
        SchemaCompatibility.checkReaderWriterCompatibility(
            current, proposed); // Can old reader read new data?

    assertThat(compatibility.getType())
        .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE);
}
```

---

## Test Data Management

### Test Data Builder Pattern

```java
public class TestOrderBuilder {

    private String orderId = "ord-" + UUID.randomUUID().toString().substring(0, 8);
    private String customerId = "cust-test";
    private BigDecimal totalAmount = BigDecimal.valueOf(99.99);
    private String currency = "USD";
    private List<OrderItem> items = List.of(
        new OrderItem("prod-default", 1, BigDecimal.TEN));
    private Instant timestamp = Instant.now();

    public static TestOrderBuilder anOrder() {
        return new TestOrderBuilder();
    }

    public TestOrderBuilder withId(String id) {
        this.orderId = id;
        return this;
    }

    public TestOrderBuilder withAmount(double amount) {
        this.totalAmount = BigDecimal.valueOf(amount);
        return this;
    }

    public TestOrderBuilder withCustomer(String customerId) {
        this.customerId = customerId;
        return this;
    }

    public String buildJson() {
        return String.format("""
            {
                "eventId": "evt-%s",
                "orderId": "%s",
                "customerId": "%s",
                "totalAmount": %s,
                "currency": "%s",
                "items": %s,
                "timestamp": "%s"
            }""",
            UUID.randomUUID(), orderId, customerId,
            totalAmount, currency,
            new ObjectMapper().writeValueAsString(items),
            timestamp);
    }

    public OrderCreatedEvent buildEvent() {
        return new OrderCreatedEvent(
            "evt-" + UUID.randomUUID(),
            orderId, customerId, totalAmount, items, timestamp);
    }
}

// Usage:
String event = TestOrderBuilder.anOrder()
    .withId("ord-test-1")
    .withAmount(150.00)
    .withCustomer("cust-vip")
    .buildJson();
```

---

## CI/CD Pipeline Integration

```yaml
# GitHub Actions example
name: Kafka Integration Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v4

      - name: Set up JDK 17
        uses: actions/setup-java@v4
        with:
          java-version: '17'
          distribution: 'temurin'

      - name: Run Unit Tests
        run: mvn test -Dgroups="unit"

      - name: Run Component Tests (Embedded Kafka)
        run: mvn test -Dgroups="component"

      - name: Run Integration Tests (Testcontainers)
        run: mvn test -Dgroups="integration"
        # Docker is available by default on ubuntu-latest

      - name: Schema Compatibility Check
        run: |
          mvn schema-registry:test-compatibility \
            -Dschema.registry.url=${{ secrets.SCHEMA_REGISTRY_URL }}

      - name: Publish Test Report
        uses: dorny/test-reporter@v1
        if: always()
        with:
          name: Test Results
          path: '**/surefire-reports/*.xml'
          reporter: java-junit
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Integration tests too slow | Developers skip them | Singleton containers, parallel tests |
| No cleanup between tests | Test interference | Unique IDs, database cleanup |
| Testing implementation not behavior | Brittle tests | Assert on outcomes, not internals |
| Skipping schema compatibility tests | Breaking changes in prod | Automated compat tests in CI |
| Not testing the full flow | Gaps in coverage | E2E tests for critical paths |
| Flaky async assertions | Unreliable CI | Awaitility with proper timeouts |

---

## Best Practices

1. **Test critical business flows end-to-end** — order creation, payment, cancellation.
2. **Use test data builders** — readable, maintainable test data.
3. **Schema compatibility tests in CI** — gate deployments on compatibility.
4. **Singleton containers** — share across test classes for speed.
5. **Tag tests** — `@Tag("unit")`, `@Tag("component")`, `@Tag("integration")`.
6. **Clean up test data** — unique IDs or explicit cleanup.
7. **Monitor test execution time** — integration tests should be < 5 minutes.
8. **Run integration tests nightly if too slow** for every commit.

---

## Interview Questions

### Q1: How do you structure integration tests for a Kafka-based microservices system?

**Answer**: Three layers: (1) **Single-service tests**: @EmbeddedKafka to test producer→Kafka→consumer within one service. (2) **Multi-service tests**: Testcontainers with Docker Compose to test cross-service flows through Kafka. (3) **E2E tests**: Full stack with HTTP client → REST API → Kafka → downstream consumer → database verification. Each layer tests different things: single-service tests verify Kafka integration mechanics, multi-service tests verify event contracts, E2E tests verify business flows.

### Q2: How do you manage test data in Kafka integration tests?

**Answer**: (1) Use unique message keys and event IDs per test (e.g., include test name or UUID). (2) Use unique consumer group IDs to avoid offset conflicts. (3) Create test data builders for readable, maintainable test events. (4) For database assertions, either use unique identifiers or clean up between tests. (5) For Kafka topics, either use per-test topics or accept that topics accumulate data (consumers with unique groups start fresh).

### Q3: How do you ensure schema changes don't break consumers in a CI/CD pipeline?

**Answer**: (1) Store schemas in version control alongside code. (2) In CI, run `SchemaCompatibility.checkReaderWriterCompatibility()` to verify backward/forward compatibility. (3) If using Schema Registry, call the compatibility test API: `POST /compatibility/subjects/{subject}/versions/latest`. (4) If incompatible, fail the build and block the PR. (5) Run consumer tests with both old and new schemas to verify runtime compatibility.

---

*Next: [07-chaos-engineering.md](./07-chaos-engineering.md) - Chaos Engineering for Kafka*

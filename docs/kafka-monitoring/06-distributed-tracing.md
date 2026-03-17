# Distributed Tracing for Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Why Distributed Tracing?](#why-tracing)
3. [OpenTelemetry + Kafka](#opentelemetry-kafka)
4. [Trace Propagation Through Kafka](#trace-propagation)
5. [Spring Boot Implementation](#spring-boot-implementation)
6. [Jaeger/Zipkin Integration](#jaeger-integration)
7. [Correlation IDs](#correlation-ids)
8. [Tracing Patterns](#tracing-patterns)
9. [Common Mistakes](#common-mistakes)
10. [Best Practices](#best-practices)
11. [Interview Questions](#interview-questions)

---

## Introduction

Distributed tracing follows a request as it flows through multiple services connected by Kafka. When a user places an order that triggers events across Order, Payment, Inventory, and Shipping services, tracing lets you see the entire flow in a single trace view — from HTTP request to final event processing.

---

## Why Distributed Tracing?

```
Without Tracing:

  User reports: "My order is stuck"
  
  You check:
    Order Service logs:   "Order ord-123 created at 10:30:00"
    Payment Service logs: "Payment processed at 10:30:02" (which order?)
    Inventory logs:       "Stock reserved at 10:30:05" (which order?)
    Shipping logs:        Nothing! (where did it fail?)
  
  Correlating logs across 4 services by timestamp? Nightmare.

With Tracing:

  Search: traceId = "abc-123-def-456"
  
  ┌─ Order Service (150ms) ─────────────────────────────────┐
  │  POST /api/orders                                       │
  │  ├── DB insert (5ms)                                    │
  │  └── Kafka send: order.events (10ms)                    │
  │                                                         │
  │  ┌─ Payment Service (200ms) ───────────────────────┐    │
  │  │  Consume: order.events                          │    │
  │  │  ├── Payment gateway call (150ms)               │    │
  │  │  └── Kafka send: payment.events (8ms)           │    │
  │  │                                                 │    │
  │  │  ┌─ Inventory Service (50ms) ──────────────┐    │    │
  │  │  │  Consume: payment.events               │    │    │
  │  │  │  ├── DB update (15ms)                  │    │    │
  │  │  │  └── Kafka send: inventory.events (5ms)│    │    │
  │  │  │                                        │    │    │
  │  │  │  ┌─ Shipping Service ──── ERROR! ──┐   │    │    │
  │  │  │  │  Consume: inventory.events      │   │    │    │
  │  │  │  │  └── API timeout after 5000ms   │   │    │    │
  │  │  │  └─────────────────────────────────┘   │    │    │
  │  │  └────────────────────────────────────────┘    │    │
  │  └────────────────────────────────────────────────┘    │
  └─────────────────────────────────────────────────────────┘
  
  Immediately see: Shipping Service API timeout caused the issue.
```

---

## OpenTelemetry + Kafka

```
OpenTelemetry (OTel) is the industry standard for tracing.

Components:
  1. SDK: Instruments your code (auto or manual)
  2. Exporter: Sends traces to a backend (Jaeger, Zipkin)
  3. Collector: Receives, processes, exports traces

With Kafka:
  ┌──────────┐     traces     ┌──────────┐     traces    ┌─────────┐
  │ Service A│───────────────►│   OTel   │──────────────►│ Jaeger  │
  │ (produce)│                │ Collector│               │         │
  └──────────┘                └──────────┘               └─────────┘
       │                           ▲
       │ Kafka headers             │ traces
       │ (traceId, spanId)         │
       ▼                     ┌──────────┐
  ┌──────────┐               │ Service B│
  │  Kafka   │──────────────►│ (consume)│
  └──────────┘               └──────────┘

Trace context is propagated via Kafka message HEADERS.
```

---

## Trace Propagation Through Kafka

```
How trace context flows through Kafka:

Producer Side:
  1. Current span context: traceId=abc, spanId=123
  2. OTel interceptor adds headers to Kafka message:
     traceparent: 00-abc-123-01
  3. Message sent to Kafka with trace headers

Consumer Side:
  1. OTel interceptor reads headers from Kafka message
  2. Creates a new span as CHILD of the producer's span
  3. Sets traceId=abc (same trace), spanId=456 (new span)
  4. Processing continues within the same trace

Kafka Message Headers:
  ┌─────────────────────────────────────────────────┐
  │ traceparent: 00-{traceId}-{spanId}-{flags}     │
  │ tracestate:  {vendor-specific data}            │
  │ baggage:     {custom propagated fields}        │
  └─────────────────────────────────────────────────┘
```

---

## Spring Boot Implementation

### Dependencies

```xml
<!-- OpenTelemetry Auto-Instrumentation -->
<dependency>
    <groupId>io.opentelemetry.instrumentation</groupId>
    <artifactId>opentelemetry-spring-boot-starter</artifactId>
</dependency>

<!-- Or use Micrometer Tracing (Spring Boot 3.x) -->
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-tracing-bridge-otel</artifactId>
</dependency>
<dependency>
    <groupId>io.opentelemetry</groupId>
    <artifactId>opentelemetry-exporter-otlp</artifactId>
</dependency>
```

### Configuration

```yaml
# application.yml
management:
  tracing:
    sampling:
      probability: 1.0  # Sample 100% in dev, reduce in prod
    propagation:
      type: w3c  # W3C Trace Context standard

otel:
  exporter:
    otlp:
      endpoint: http://jaeger-collector:4317
  service:
    name: ${spring.application.name}
  resource:
    attributes:
      environment: ${ENVIRONMENT:dev}
      version: ${APP_VERSION:unknown}
```

### Manual Span Creation

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final Tracer tracer;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public Order createOrder(CreateOrderRequest request) {
        // Create a custom span for business logic
        Span span = tracer.nextSpan()
            .name("order.create")
            .tag("customer.id", request.customerId())
            .tag("order.amount", request.amount().toString())
            .start();

        try (Tracer.SpanInScope ws = tracer.withSpan(span)) {
            // Business logic
            Order order = processOrder(request);

            // Kafka send — trace context auto-propagated via headers
            kafkaTemplate.send("order.events", order.getId(),
                serialize(order));

            span.tag("order.id", order.getId());
            span.event("order.published");

            return order;
        } catch (Exception e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
```

### Consumer Trace Continuation

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventHandler {

    private final Tracer tracer;
    private final PaymentService paymentService;

    @KafkaListener(topics = "order.events")
    public void handleOrder(ConsumerRecord<String, String> record) {
        // Trace context is automatically extracted from Kafka headers
        // Current span is a child of the producer's span

        Span currentSpan = tracer.currentSpan();
        if (currentSpan != null) {
            currentSpan.tag("order.id", record.key());
            currentSpan.tag("topic", record.topic());
            currentSpan.tag("partition",
                String.valueOf(record.partition()));
        }

        // Process — all downstream calls are part of the same trace
        paymentService.processPayment(
            deserialize(record.value()));

        if (currentSpan != null) {
            currentSpan.event("payment.processed");
        }
    }
}
```

---

## Correlation IDs

```
Correlation IDs complement tracing for business-level tracking:

Trace ID:  Technical — links spans across services (auto-generated)
Correlation ID: Business — links a business flow (you generate it)

Example:
  User places order → correlationId = "user-123-order-456"
  
  All events carry this correlationId:
    OrderCreated:     {correlationId: "user-123-order-456"}
    PaymentProcessed: {correlationId: "user-123-order-456"}
    StockReserved:    {correlationId: "user-123-order-456"}
    ShipmentCreated:  {correlationId: "user-123-order-456"}

  Search logs: grep "user-123-order-456" → see entire business flow
  Search traces: filter by correlationId tag → see trace view
```

### Implementation

```java
@Component
public class CorrelationIdFilter implements Filter {

    @Override
    public void doFilter(ServletRequest request, ServletResponse response,
            FilterChain chain) throws IOException, ServletException {

        HttpServletRequest httpRequest = (HttpServletRequest) request;

        String correlationId = httpRequest.getHeader("X-Correlation-ID");
        if (correlationId == null) {
            correlationId = UUID.randomUUID().toString();
        }

        MDC.put("correlationId", correlationId);

        try {
            chain.doFilter(request, response);
        } finally {
            MDC.remove("correlationId");
        }
    }
}

// Propagate via Kafka headers
@Component
public class CorrelationIdKafkaInterceptor
        implements ProducerInterceptor<String, String> {

    @Override
    public ProducerRecord<String, String> onSend(
            ProducerRecord<String, String> record) {
        String correlationId = MDC.get("correlationId");
        if (correlationId != null) {
            record.headers().add("correlationId",
                correlationId.getBytes());
        }
        return record;
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| No trace propagation through Kafka | Broken traces | Use OTel Kafka interceptors |
| 100% sampling in production | High overhead | Sample 10-50% in prod |
| Not including business context | Traces lack meaning | Add order ID, customer ID as tags |
| Missing correlation IDs | Can't trace business flows | Propagate via Kafka headers + MDC |
| Not tracing error paths | Errors invisible | Always set span.error(exception) |

---

## Best Practices

1. **Use W3C Trace Context** — industry standard propagation format.
2. **Auto-instrument with OTel** — reduces manual code.
3. **Add business context** — tag spans with order ID, customer ID.
4. **Sample appropriately** — 100% in dev, 10-50% in production.
5. **Propagate correlation IDs** — complement trace IDs with business IDs.
6. **Trace error paths** — mark spans as errors with exception details.
7. **Set up Jaeger/Zipkin** — visualize traces across services.
8. **Store traces** — retain for at least 7 days for debugging.

---

## Interview Questions

### Q1: How does trace context propagate through Kafka?

**Answer**: OpenTelemetry (or Micrometer Tracing) injects trace context into Kafka message headers. The producer's OTel interceptor adds the `traceparent` header containing the trace ID, span ID, and flags. When the consumer reads the message, the consumer's OTel interceptor extracts the trace context from headers and creates a new child span linked to the producer's span. This means the entire flow — from HTTP request through Kafka to consumer processing — appears as a single trace.

### Q2: What's the difference between a trace ID and a correlation ID?

**Answer**: A trace ID is technical infrastructure — automatically generated by the tracing framework, links spans across services for a single request flow. A correlation ID is a business concept — explicitly created and propagated to link related business operations (e.g., all events for a specific order). Trace IDs change with each new request; correlation IDs persist across the entire business lifecycle. Use both: trace IDs for technical debugging, correlation IDs for business flow tracking.

---

*Next: [07-alerting-strategies.md](./07-alerting-strategies.md) - Alerting Strategies*

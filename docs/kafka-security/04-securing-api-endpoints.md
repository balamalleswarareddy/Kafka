# Securing API Endpoints in Kafka-Backed Systems

## Table of Contents

- [Introduction](#introduction)
- [Learning Objectives](#learning-objectives)
- [The Problem: Exposing Kafka Through APIs](#the-problem)
- [Security Architecture Overview](#security-architecture-overview)
- [Layer 1: Transport Security (TLS/SSL)](#layer-1-transport-security)
  - [Configuring TLS for Spring Boot APIs](#configuring-tls-for-spring-boot-apis)
  - [End-to-End Encryption: API to Kafka](#end-to-end-encryption)
- [Layer 2: API Authentication and Rate Limiting](#layer-2-api-authentication)
  - [Spring Security Configuration for Kafka APIs](#spring-security-configuration)
  - [Rate Limiting with Bucket4j](#rate-limiting)
- [Layer 3: Input Validation and Sanitization](#layer-3-input-validation)
  - [Validating Before Producing to Kafka](#validating-before-producing)
  - [Schema Validation at the API Layer](#schema-validation)
- [Layer 4: Kafka-Specific API Security](#layer-4-kafka-specific-security)
  - [Preventing Topic Injection](#preventing-topic-injection)
  - [Securing Admin APIs](#securing-admin-apis)
  - [Protecting Consumer Group Management](#protecting-consumer-group-management)
- [Layer 5: Data Protection](#layer-5-data-protection)
  - [Field-Level Encryption Before Kafka](#field-level-encryption)
  - [PII Masking in Kafka Messages](#pii-masking)
  - [Encryption at Rest](#encryption-at-rest)
- [Production Scenario: Financial Trading Platform](#production-scenario)
- [Complete Secure API Example](#complete-secure-api-example)
- [Configuration Reference](#configuration-reference)
- [Common Mistakes](#common-mistakes)
- [Performance Considerations](#performance-considerations)
- [Edge Cases](#edge-cases)
- [Best Practices](#best-practices)
- [Comparison: Security Approaches](#comparison)
- [Interview Questions](#interview-questions)

---

## Introduction

APIs are the entry points through which data enters and exits a Kafka-backed system. Every API endpoint that produces to or consumes from Kafka is a potential attack surface. A single unsecured endpoint can lead to:

- Unauthorized data injection into Kafka topics.
- Data exfiltration from sensitive topics.
- Denial-of-service attacks that overwhelm Kafka brokers.
- Data corruption through malformed messages.

This document covers the complete security stack for API endpoints in Kafka-backed microservices, from transport encryption to field-level data protection.

---

## Learning Objectives

After reading this document, you will be able to:

1. Configure end-to-end TLS encryption from API clients through Kafka brokers.
2. Implement authentication, authorization, and rate limiting for Kafka-facing APIs.
3. Validate and sanitize all data before it enters Kafka.
4. Prevent Kafka-specific attacks like topic injection and consumer group hijacking.
5. Implement field-level encryption and PII masking for sensitive data in Kafka messages.

---

## The Problem

### API Endpoints as Attack Vectors

```
ATTACK SURFACE MAP:

  External Client
       │
       ▼
  ┌──────────────────────────────────────────────────────────────────┐
  │  API Endpoint: POST /api/orders                                  │
  │                                                                  │
  │  Attack Vector 1: No TLS                                         │
  │  └─ Man-in-the-middle can read/modify requests                   │
  │                                                                  │
  │  Attack Vector 2: No Authentication                              │
  │  └─ Anyone can submit orders, flood Kafka                        │
  │                                                                  │
  │  Attack Vector 3: No Input Validation                            │
  │  └─ Malformed JSON → deserialization errors in ALL consumers     │
  │  └─ Oversized payloads → broker storage exhaustion               │
  │                                                                  │
  │  Attack Vector 4: Topic Injection                                │
  │  └─ If topic name comes from user input:                         │
  │     POST /api/events?topic=__consumer_offsets ← CATASTROPHIC     │
  │                                                                  │
  │  Attack Vector 5: No Rate Limiting                               │
  │  └─ 1M requests/sec → Kafka broker out of memory                 │
  │                                                                  │
  │  Attack Vector 6: PII in Plaintext                               │
  │  └─ SSN, credit card numbers stored in Kafka logs forever        │
  └──────────────────────────────────────────────────────────────────┘
```

---

## Security Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    SECURE API-TO-KAFKA ARCHITECTURE                      │
│                                                                          │
│  ┌─────────┐  HTTPS  ┌───────────┐        ┌──────────────┐             │
│  │  Client  │────────>│   WAF /   │───────>│  API Gateway │             │
│  │          │  TLS1.3 │   CDN     │  TLS   │  (Spring)    │             │
│  └─────────┘         └───────────┘        └──────┬───────┘             │
│                                                    │                     │
│                                   ┌────────────────┼────────────────┐   │
│                                   │                │                │   │
│                                   ▼                ▼                ▼   │
│                          ┌──────────────┐  ┌────────────┐  ┌────────┐  │
│                          │ Auth Filter  │  │ Rate Limit │  │ Input  │  │
│                          │ (JWT/OAuth)  │  │ (Bucket4j) │  │ Valid. │  │
│                          └──────┬───────┘  └─────┬──────┘  └───┬────┘  │
│                                 │                │              │       │
│                                 └────────┬───────┘──────────────┘       │
│                                          ▼                              │
│                                 ┌──────────────────┐                    │
│                                 │  Business Logic   │                   │
│                                 │  + RBAC Check     │                   │
│                                 │  + PII Encryption  │                  │
│                                 └────────┬─────────┘                    │
│                                          ▼                              │
│                                 ┌──────────────────┐                    │
│                                 │  Kafka Producer   │                   │
│                                 │  (mTLS/SASL)     │                   │
│                                 └────────┬─────────┘                    │
│                                          ▼                              │
│                                 ┌──────────────────┐                    │
│                                 │  Kafka Cluster    │                   │
│                                 │  (ACLs + TLS +   │                   │
│                                 │   Encryption)     │                   │
│                                 └──────────────────┘                    │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## Layer 1: Transport Security

### Configuring TLS for Spring Boot APIs

**application.yml — HTTPS Configuration:**

```yaml
server:
  port: 8443
  ssl:
    enabled: true
    key-store: classpath:certs/api-server.p12
    key-store-password: ${API_KEYSTORE_PASSWORD}
    key-store-type: PKCS12
    protocol: TLS
    enabled-protocols: TLSv1.3  # Only TLS 1.3 (most secure)
    ciphers:
      - TLS_AES_256_GCM_SHA384
      - TLS_AES_128_GCM_SHA256
      - TLS_CHACHA20_POLY1305_SHA256

  # Force HTTPS — redirect HTTP to HTTPS
  http:
    redirect-to-https: true

  # Security headers
  servlet:
    session:
      cookie:
        secure: true
        http-only: true
        same-site: strict
```

**Force HTTPS in Spring Security:**

```java
package com.example.api.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.header.writers.ReferrerPolicyHeaderWriter;

@Configuration
public class TransportSecurityConfig {

    @Bean
    public SecurityFilterChain transportSecurity(HttpSecurity http) throws Exception {
        return http
                // Require HTTPS for all requests
                .requiresChannel(channel -> channel
                        .anyRequest().requiresSecure()
                )
                // Security headers
                .headers(headers -> headers
                        // Strict Transport Security: browser remembers to use HTTPS
                        .httpStrictTransportSecurity(hsts -> hsts
                                .includeSubDomains(true)
                                .maxAgeInSeconds(31536000)  // 1 year
                        )
                        // Prevent content type sniffing
                        .contentTypeOptions(cto -> {})
                        // Prevent clickjacking
                        .frameOptions(fo -> fo.deny())
                        // Control referrer information
                        .referrerPolicy(rp -> rp
                                .policy(ReferrerPolicyHeaderWriter.ReferrerPolicy.STRICT_ORIGIN_WHEN_CROSS_ORIGIN)
                        )
                )
                .build();
    }
}
```

### End-to-End Encryption: API to Kafka

```
Client ──HTTPS (TLS 1.3)──> API Gateway ──mTLS──> Kafka Broker ──TLS──> Kafka Broker (replica)

Every link in the chain is encrypted:
1. Client → API: HTTPS with TLS 1.3
2. API → Kafka: mTLS (mutual authentication + encryption)
3. Broker → Broker: SSL (inter-broker replication)
4. Broker → Disk: Encryption at rest (filesystem-level or Kafka plugin)
```

**Kafka Producer TLS Configuration (for the API service):**

```java
package com.example.api.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaSecureProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Idempotent producer — prevents duplicate messages
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // mTLS to Kafka
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, "${KAFKA_KEYSTORE_PATH}");
        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "${KAFKA_KEYSTORE_PASSWORD}");
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "${KAFKA_TRUSTSTORE_PATH}");
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "${KAFKA_TRUSTSTORE_PASSWORD}");
        props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "https");

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

---

## Layer 2: API Authentication

### Spring Security Configuration {#spring-security-configuration}

**SecureApiConfig.java — Complete Security Configuration:**

```java
package com.example.api.config;

import com.example.api.filter.JwtAuthenticationFilter;
import com.example.api.filter.RequestLoggingFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.CorsConfigurationSource;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;

import java.util.List;

@Configuration
@EnableWebSecurity
@EnableMethodSecurity  // Enables @PreAuthorize on controller methods
public class SecureApiConfig {

    private final JwtAuthenticationFilter jwtFilter;
    private final RequestLoggingFilter requestLoggingFilter;

    public SecureApiConfig(JwtAuthenticationFilter jwtFilter,
                           RequestLoggingFilter requestLoggingFilter) {
        this.jwtFilter = jwtFilter;
        this.requestLoggingFilter = requestLoggingFilter;
    }

    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        return http
                .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .csrf(csrf -> csrf.disable())
                .cors(cors -> cors.configurationSource(corsConfig()))

                .authorizeHttpRequests(auth -> auth
                        // Public endpoints
                        .requestMatchers("/health", "/readiness", "/metrics").permitAll()
                        .requestMatchers("/auth/**").permitAll()

                        // Kafka producer endpoints — require specific roles
                        .requestMatchers("POST", "/api/orders/**").hasRole("ORDER_WRITE")
                        .requestMatchers("DELETE", "/api/orders/**").hasRole("ORDER_ADMIN")
                        .requestMatchers("GET", "/api/orders/**").hasAnyRole("ORDER_READ", "ORDER_WRITE", "ORDER_ADMIN")

                        // Kafka admin endpoints — highly restricted
                        .requestMatchers("/api/admin/kafka/**").hasRole("KAFKA_ADMIN")

                        // Kafka consumer endpoints (if exposing consumed data via API)
                        .requestMatchers("GET", "/api/events/**").hasRole("EVENT_READ")

                        // Everything else requires authentication
                        .anyRequest().authenticated()
                )

                // Add custom filters
                .addFilterBefore(requestLoggingFilter, UsernamePasswordAuthenticationFilter.class)
                .addFilterBefore(jwtFilter, UsernamePasswordAuthenticationFilter.class)

                .build();
    }

    @Bean
    public CorsConfigurationSource corsConfig() {
        CorsConfiguration config = new CorsConfiguration();
        config.setAllowedOrigins(List.of(
                "https://app.example.com",
                "https://admin.example.com"
        ));
        config.setAllowedMethods(List.of("GET", "POST", "PUT", "DELETE"));
        config.setAllowedHeaders(List.of("Authorization", "Content-Type", "X-Request-ID"));
        config.setExposedHeaders(List.of("X-Request-ID", "X-RateLimit-Remaining"));
        config.setAllowCredentials(true);
        config.setMaxAge(3600L);

        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/api/**", config);
        return source;
    }
}
```

### Rate Limiting {#rate-limiting}

**Why rate limit Kafka-facing APIs:** A burst of API requests translates directly to a burst of Kafka produce calls. Without rate limiting, a single aggressive client can:
- Fill up Kafka partitions, causing storage pressure.
- Overwhelm consumer groups that can't keep up.
- Trigger producer-side backpressure, causing timeouts for legitimate clients.

**Dependencies (pom.xml):**

```xml
<dependency>
    <groupId>com.bucket4j</groupId>
    <artifactId>bucket4j-core</artifactId>
    <version>8.10.1</version>
</dependency>
```

**RateLimitFilter.java:**

```java
package com.example.api.filter;

import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-user rate limiting for Kafka-facing API endpoints.
 *
 * WHY per-user (not per-IP):
 * - Multiple users may share an IP (corporate NAT, VPN).
 * - A single user with multiple devices should have one shared limit.
 * - Rate limits should correspond to business tiers (free: 100 req/min, premium: 1000 req/min).
 */
@Component
public class RateLimitFilter extends OncePerRequestFilter {

    // Per-user token buckets
    private final Map<String, Bucket> userBuckets = new ConcurrentHashMap<>();

    // Default: 100 requests per minute, burst of 20
    private static final long REQUESTS_PER_MINUTE = 100;
    private static final long BURST_CAPACITY = 20;

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {

        // Extract user ID from authenticated context
        String userId = request.getUserPrincipal() != null
                ? request.getUserPrincipal().getName()
                : request.getRemoteAddr();  // Fall back to IP for unauthenticated requests

        Bucket bucket = userBuckets.computeIfAbsent(userId, this::createBucket);

        if (bucket.tryConsume(1)) {
            // Request allowed — add rate limit headers
            response.setHeader("X-RateLimit-Remaining",
                    String.valueOf(bucket.getAvailableTokens()));
            filterChain.doFilter(request, response);
        } else {
            // Rate limited
            response.setStatus(429);
            response.setContentType("application/json");
            response.setHeader("Retry-After", "60");
            response.getWriter().write("""
                    {
                        "error": "Rate limit exceeded",
                        "code": "RATE_001",
                        "message": "Too many requests. Please retry after 60 seconds.",
                        "limit": %d,
                        "window": "60s"
                    }
                    """.formatted(REQUESTS_PER_MINUTE));
        }
    }

    private Bucket createBucket(String userId) {
        Bandwidth limit = Bandwidth.classic(
                REQUESTS_PER_MINUTE,
                Refill.greedy(REQUESTS_PER_MINUTE, Duration.ofMinutes(1))
        );
        Bandwidth burst = Bandwidth.classic(
                BURST_CAPACITY,
                Refill.intervally(BURST_CAPACITY, Duration.ofSeconds(10))
        );

        return Bucket.builder()
                .addLimit(limit)
                .addLimit(burst)
                .build();
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        // Don't rate limit health checks and metrics
        String path = request.getRequestURI();
        return path.equals("/health") || path.equals("/metrics");
    }
}
```

---

## Layer 3: Input Validation

### Validating Before Producing to Kafka

**Why validate at the API layer (not the consumer):**
- A malformed message in Kafka is permanent (until retention expires).
- Every consumer of that topic will encounter the malformed message.
- One bad message can poison hundreds of consumers.
- It's far cheaper to reject at the API than to handle errors in N consumers.

**OrderRequest.java — Validated DTO:**

```java
package com.example.api.dto;

import jakarta.validation.constraints.*;
import java.math.BigDecimal;

/**
 * Every field that will end up in a Kafka message MUST be validated here.
 *
 * WHY strict validation:
 * - Kafka messages are immutable once produced.
 * - Consumers in different languages (Java, Python, Go) may handle
 *   unexpected data differently.
 * - Oversized messages can exceed Kafka's max.message.bytes and fail silently.
 */
public record OrderRequest(

        @NotBlank(message = "Item name is required")
        @Size(min = 1, max = 200, message = "Item name must be 1-200 characters")
        @Pattern(regexp = "^[a-zA-Z0-9\\s\\-_]+$",
                message = "Item name contains invalid characters")
        String item,

        @NotNull(message = "Quantity is required")
        @Min(value = 1, message = "Quantity must be at least 1")
        @Max(value = 10000, message = "Quantity cannot exceed 10,000")
        Integer quantity,

        @NotNull(message = "Price is required")
        @DecimalMin(value = "0.01", message = "Price must be positive")
        @DecimalMax(value = "999999.99", message = "Price exceeds maximum")
        BigDecimal price,

        @Size(max = 500, message = "Notes cannot exceed 500 characters")
        String notes
) {}
```

**SecureOrderController.java — Validated API Endpoint:**

```java
package com.example.api.controller;

import com.example.api.dto.OrderRequest;
import com.example.api.kafka.SecureKafkaProducer;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@Validated
public class SecureOrderController {

    private static final Logger log = LoggerFactory.getLogger(SecureOrderController.class);

    // Maximum allowed payload size for Kafka messages (< broker's max.message.bytes)
    private static final int MAX_KAFKA_MESSAGE_BYTES = 900_000;  // 900 KB safety margin

    private final SecureKafkaProducer producer;
    private final ObjectMapper objectMapper;

    public SecureOrderController(SecureKafkaProducer producer, ObjectMapper objectMapper) {
        this.producer = producer;
        this.objectMapper = objectMapper;
    }

    @PostMapping
    @PreAuthorize("hasRole('ORDER_WRITE')")
    public ResponseEntity<?> createOrder(
            @AuthenticationPrincipal String userId,
            @Valid @RequestBody OrderRequest request) throws Exception {

        String orderId = UUID.randomUUID().toString();

        // Build the Kafka event
        var orderEvent = Map.of(
                "orderId", orderId,
                "userId", userId,
                "item", request.item(),
                "quantity", request.quantity(),
                "price", request.price().toString(),
                "notes", request.notes() != null ? request.notes() : "",
                "createdAt", Instant.now().toString()
        );

        String eventJson = objectMapper.writeValueAsString(orderEvent);

        // Validate message size BEFORE producing
        if (eventJson.getBytes().length > MAX_KAFKA_MESSAGE_BYTES) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Payload too large",
                    "code", "VAL_002",
                    "maxBytes", MAX_KAFKA_MESSAGE_BYTES
            ));
        }

        // Produce to Kafka (topic is hardcoded — never from user input)
        producer.sendSecure("orders-topic", userId, "ORDER_CREATED", eventJson);

        log.info("Order {} created by user '{}' for item '{}'",
                orderId, userId, request.item());

        return ResponseEntity.accepted().body(Map.of(
                "orderId", orderId,
                "status", "ACCEPTED"
        ));
    }
}
```

### Schema Validation at the API Layer

**JsonSchemaValidator.java — Validate Against JSON Schema Before Producing:**

```java
package com.example.api.validation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Validates Kafka message payloads against JSON schemas before producing.
 *
 * WHY validate with a schema:
 * - DTO validation catches basic issues (null, min/max).
 * - Schema validation catches structural issues (unexpected fields, wrong types).
 * - The same schema can be shared with consumers for contract testing.
 * - Prevents schema drift where producer and consumer disagree on format.
 */
@Component
public class JsonSchemaValidator {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<String, JsonSchema> schemas = new HashMap<>();

    @PostConstruct
    public void loadSchemas() throws Exception {
        JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7);

        // Load schema for each event type
        schemas.put("ORDER_CREATED", loadSchema(factory, "schemas/order-created.json"));
        schemas.put("ORDER_CANCELLED", loadSchema(factory, "schemas/order-cancelled.json"));
        schemas.put("PAYMENT_PROCESSED", loadSchema(factory, "schemas/payment-processed.json"));
    }

    /**
     * Validate a JSON payload against the schema for the given event type.
     *
     * @return Empty set if valid, set of error messages if invalid.
     */
    public Set<ValidationMessage> validate(String eventType, String jsonPayload) throws Exception {
        JsonSchema schema = schemas.get(eventType);
        if (schema == null) {
            throw new IllegalArgumentException("No schema registered for event type: " + eventType);
        }

        JsonNode jsonNode = objectMapper.readTree(jsonPayload);
        return schema.validate(jsonNode);
    }

    private JsonSchema loadSchema(JsonSchemaFactory factory, String path) throws Exception {
        try (InputStream is = new ClassPathResource(path).getInputStream()) {
            return factory.getSchema(is);
        }
    }
}
```

**order-created.json — JSON Schema:**

```json
{
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "OrderCreated",
    "type": "object",
    "required": ["orderId", "userId", "item", "quantity", "price", "createdAt"],
    "properties": {
        "orderId": {
            "type": "string",
            "format": "uuid"
        },
        "userId": {
            "type": "string",
            "minLength": 1,
            "maxLength": 100
        },
        "item": {
            "type": "string",
            "minLength": 1,
            "maxLength": 200,
            "pattern": "^[a-zA-Z0-9\\s\\-_]+$"
        },
        "quantity": {
            "type": "integer",
            "minimum": 1,
            "maximum": 10000
        },
        "price": {
            "type": "string",
            "pattern": "^\\d+\\.\\d{2}$"
        },
        "notes": {
            "type": "string",
            "maxLength": 500
        },
        "createdAt": {
            "type": "string",
            "format": "date-time"
        }
    },
    "additionalProperties": false
}
```

---

## Layer 4: Kafka-Specific Security

### Preventing Topic Injection

**The vulnerability:**

```java
// DANGEROUS: Topic name from user input
@PostMapping("/api/events")
public void publishEvent(@RequestParam String topic, @RequestBody String payload) {
    kafkaTemplate.send(topic, payload);  // User controls which topic to write to!
}

// An attacker sends: POST /api/events?topic=__consumer_offsets
// This corrupts Kafka's internal offset tracking → catastrophic failure
```

**The fix:**

```java
package com.example.api.kafka;

import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * Whitelist of topics that the API is allowed to produce to.
 *
 * WHY whitelist instead of blacklist:
 * - Kafka adds new internal topics with new versions.
 * - A blacklist can miss new internal topics.
 * - A whitelist ensures only explicitly approved topics are writable.
 */
@Component
public class TopicWhitelist {

    // Only these topics can be produced to through the API
    private static final Set<String> ALLOWED_TOPICS = Set.of(
            "orders-topic",
            "orders-cancelled",
            "payment-requests",
            "notifications"
    );

    // Kafka internal topic prefixes — NEVER writable through APIs
    private static final Set<String> BLOCKED_PREFIXES = Set.of(
            "__",           // __consumer_offsets, __transaction_state
            "_schemas",     // Schema Registry internal topic
            "_confluent",   // Confluent internal topics
            "connect-"      // Kafka Connect internal topics
    );

    public boolean isAllowed(String topic) {
        if (topic == null || topic.isBlank()) {
            return false;
        }

        // Check blocked prefixes first (defense in depth)
        for (String prefix : BLOCKED_PREFIXES) {
            if (topic.startsWith(prefix)) {
                return false;
            }
        }

        return ALLOWED_TOPICS.contains(topic);
    }
}
```

**Usage in the producer:**

```java
@Component
public class SecureKafkaProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TopicWhitelist topicWhitelist;

    public SecureKafkaProducer(KafkaTemplate<String, String> kafkaTemplate,
                                TopicWhitelist topicWhitelist) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicWhitelist = topicWhitelist;
    }

    public void sendSecure(String topic, String key, String eventType, String value) {
        if (!topicWhitelist.isAllowed(topic)) {
            throw new SecurityException(
                    "Attempted to produce to unauthorized topic: " + topic);
        }

        // ... produce with headers (see previous documents) ...
        kafkaTemplate.send(topic, key, value);
    }
}
```

### Securing Admin APIs

If your system exposes Kafka admin operations through APIs (topic creation, consumer group management), these must be heavily restricted.

**KafkaAdminController.java:**

```java
package com.example.api.controller;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Admin API for Kafka operations.
 *
 * SECURITY CONTROLS:
 * 1. Requires KAFKA_ADMIN role (very few users should have this).
 * 2. Topic names are validated against a strict pattern.
 * 3. All operations are audit-logged with the admin's identity.
 * 4. Rate limited to 10 requests per minute (admin operations are rare).
 */
@RestController
@RequestMapping("/api/admin/kafka")
@PreAuthorize("hasRole('KAFKA_ADMIN')")
public class KafkaAdminController {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminController.class);

    // Topic names must match: {team}-{environment}-{name}
    // Examples: payments-prod-transactions, orders-staging-events
    private static final Pattern TOPIC_NAME_PATTERN =
            Pattern.compile("^[a-z]+-(?:prod|staging|dev)-[a-z][a-z0-9-]{0,99}$");

    private final AdminClient adminClient;

    public KafkaAdminController(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    @PostMapping("/topics")
    public ResponseEntity<?> createTopic(
            @AuthenticationPrincipal String adminUserId,
            @RequestBody CreateTopicRequest request) {

        // Validate topic name format
        if (!TOPIC_NAME_PATTERN.matcher(request.name()).matches()) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Invalid topic name",
                    "pattern", TOPIC_NAME_PATTERN.pattern(),
                    "example", "payments-prod-transactions"
            ));
        }

        // Validate partition count
        if (request.partitions() < 1 || request.partitions() > 64) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Partitions must be between 1 and 64"
            ));
        }

        // Create the topic
        NewTopic topic = new NewTopic(request.name(), request.partitions(), (short) 3);

        try {
            adminClient.createTopics(Collections.singleton(topic)).all().get();
        } catch (Exception e) {
            log.error("Admin '{}' failed to create topic '{}'", adminUserId, request.name(), e);
            return ResponseEntity.internalServerError().body(Map.of(
                    "error", "Failed to create topic: " + e.getMessage()
            ));
        }

        // Audit log
        log.info("AUDIT: Admin '{}' created topic '{}' with {} partitions",
                adminUserId, request.name(), request.partitions());

        return ResponseEntity.ok(Map.of(
                "topic", request.name(),
                "partitions", request.partitions(),
                "status", "CREATED"
        ));
    }

    public record CreateTopicRequest(String name, int partitions) {}
}
```

### Protecting Consumer Group Management

```java
package com.example.api.controller;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Consumer group management API.
 *
 * WHY protect consumer group operations:
 * - Deleting a consumer group resets all offsets → reprocessing of all messages.
 * - Altering group offsets can skip or duplicate message processing.
 * - Listing groups reveals internal service architecture to potential attackers.
 */
@RestController
@RequestMapping("/api/admin/kafka/consumer-groups")
@PreAuthorize("hasRole('KAFKA_ADMIN')")
public class ConsumerGroupAdminController {

    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupAdminController.class);

    private final AdminClient adminClient;

    public ConsumerGroupAdminController(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    @GetMapping
    public ResponseEntity<?> listConsumerGroups(@AuthenticationPrincipal String adminUserId) {
        try {
            Collection<ConsumerGroupListing> groups =
                    adminClient.listConsumerGroups().all().get();

            List<Map<String, Object>> result = groups.stream()
                    .map(g -> Map.<String, Object>of(
                            "groupId", g.groupId(),
                            "isSimpleConsumerGroup", g.isSimpleConsumerGroup()
                    ))
                    .toList();

            log.info("AUDIT: Admin '{}' listed {} consumer groups", adminUserId, result.size());
            return ResponseEntity.ok(result);

        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(Map.of(
                    "error", "Failed to list consumer groups: " + e.getMessage()
            ));
        }
    }

    @DeleteMapping("/{groupId}")
    public ResponseEntity<?> deleteConsumerGroup(
            @AuthenticationPrincipal String adminUserId,
            @PathVariable String groupId) {

        // Extra confirmation required for destructive operations
        log.warn("AUDIT: Admin '{}' DELETING consumer group '{}'", adminUserId, groupId);

        try {
            adminClient.deleteConsumerGroups(List.of(groupId)).all().get();

            log.info("AUDIT: Admin '{}' successfully deleted consumer group '{}'",
                    adminUserId, groupId);

            return ResponseEntity.ok(Map.of(
                    "groupId", groupId,
                    "status", "DELETED"
            ));

        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(Map.of(
                    "error", "Failed to delete consumer group: " + e.getMessage()
            ));
        }
    }
}
```

---

## Layer 5: Data Protection

### Field-Level Encryption Before Kafka

For sensitive data (PII, financial data), encrypt specific fields before producing to Kafka so that even if someone gains access to the topic, they cannot read the sensitive data.

**FieldEncryptionService.java:**

```java
package com.example.api.security;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * AES-256-GCM field-level encryption for Kafka message fields.
 *
 * WHY field-level (not message-level) encryption:
 * - Consumers that don't need sensitive fields can still process the message.
 * - Kafka Streams can route/filter messages by non-encrypted fields.
 * - Different fields can be encrypted with different keys (e.g., PII key vs financial key).
 *
 * WHY AES-256-GCM:
 * - AES-256: Approved for classified data by NIST/NSA.
 * - GCM mode: Provides both encryption and authentication (AEAD).
 * - Prevents tampering: If the ciphertext is modified, decryption fails.
 *
 * FORMAT of encrypted field:
 * Base64( version_byte || 12-byte-IV || ciphertext || 16-byte-auth-tag )
 */
public class FieldEncryptionService {

    private static final String ALGORITHM = "AES/GCM/NoPadding";
    private static final int GCM_IV_LENGTH = 12;   // 96 bits — NIST recommended
    private static final int GCM_TAG_LENGTH = 128;  // 128 bits — maximum security
    private static final byte VERSION = 0x01;        // Schema version for future migration

    private final SecretKey secretKey;
    private final SecureRandom secureRandom;

    public FieldEncryptionService(String base64Key) {
        byte[] keyBytes = Base64.getDecoder().decode(base64Key);
        if (keyBytes.length != 32) {
            throw new IllegalArgumentException("Key must be 256 bits (32 bytes)");
        }
        this.secretKey = new SecretKeySpec(keyBytes, "AES");
        this.secureRandom = new SecureRandom();
    }

    /**
     * Encrypt a plaintext field value.
     *
     * @param plaintext The sensitive value (e.g., SSN, credit card number)
     * @return Base64-encoded encrypted value safe for JSON/Kafka
     */
    public String encrypt(String plaintext) throws Exception {
        // Generate random IV for each encryption (CRITICAL: never reuse IVs with GCM)
        byte[] iv = new byte[GCM_IV_LENGTH];
        secureRandom.nextBytes(iv);

        Cipher cipher = Cipher.getInstance(ALGORITHM);
        cipher.init(Cipher.ENCRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH, iv));

        byte[] ciphertext = cipher.doFinal(plaintext.getBytes());

        // Pack: version + IV + ciphertext
        ByteBuffer buffer = ByteBuffer.allocate(1 + iv.length + ciphertext.length);
        buffer.put(VERSION);
        buffer.put(iv);
        buffer.put(ciphertext);

        return Base64.getEncoder().encodeToString(buffer.array());
    }

    /**
     * Decrypt an encrypted field value.
     */
    public String decrypt(String encryptedBase64) throws Exception {
        byte[] data = Base64.getDecoder().decode(encryptedBase64);
        ByteBuffer buffer = ByteBuffer.wrap(data);

        byte version = buffer.get();
        if (version != VERSION) {
            throw new IllegalArgumentException("Unsupported encryption version: " + version);
        }

        byte[] iv = new byte[GCM_IV_LENGTH];
        buffer.get(iv);

        byte[] ciphertext = new byte[buffer.remaining()];
        buffer.get(ciphertext);

        Cipher cipher = Cipher.getInstance(ALGORITHM);
        cipher.init(Cipher.DECRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH, iv));

        return new String(cipher.doFinal(ciphertext));
    }
}
```

**Using Field Encryption in the Order API:**

```java
@PostMapping("/api/orders")
public ResponseEntity<?> createOrder(
        @AuthenticationPrincipal String userId,
        @Valid @RequestBody OrderWithPaymentRequest request) throws Exception {

    // Encrypt sensitive payment fields BEFORE producing to Kafka
    var orderEvent = Map.of(
            "orderId", UUID.randomUUID().toString(),
            "userId", userId,
            "item", request.item(),
            "quantity", request.quantity(),
            "price", request.price().toString(),
            // Encrypted fields — only payment-service can decrypt these
            "creditCardNumber", fieldEncryption.encrypt(request.creditCardNumber()),
            "cvv", fieldEncryption.encrypt(request.cvv()),
            "createdAt", Instant.now().toString()
    );

    // The Kafka message contains encrypted PII — safe even if topic is accessed
    producer.sendSecure("orders-topic", userId, "ORDER_CREATED",
            objectMapper.writeValueAsString(orderEvent));

    return ResponseEntity.accepted().body(Map.of("status", "ACCEPTED"));
}
```

### PII Masking in Kafka Messages

For non-encrypted PII that needs to be readable but redacted in logs and non-privileged consumers:

```java
package com.example.api.security;

import java.util.regex.Pattern;

/**
 * Masks PII fields for logging and non-privileged access.
 *
 * WHY mask instead of encrypt for some fields:
 * - Masked data retains partial information (e.g., last 4 digits of credit card)
 *   which is useful for debugging without exposing the full value.
 * - Encrypted data is fully opaque — not useful for logs or support queries.
 */
public class PiiMasker {

    // Credit card: show last 4 digits
    public static String maskCreditCard(String cc) {
        if (cc == null || cc.length() < 4) return "****";
        return "****-****-****-" + cc.substring(cc.length() - 4);
    }

    // Email: show first char and domain
    public static String maskEmail(String email) {
        if (email == null || !email.contains("@")) return "***@***.***";
        int atIndex = email.indexOf("@");
        return email.charAt(0) + "***" + email.substring(atIndex);
    }

    // SSN: show last 4 digits
    public static String maskSsn(String ssn) {
        if (ssn == null || ssn.length() < 4) return "***-**-****";
        return "***-**-" + ssn.substring(ssn.length() - 4);
    }

    // Phone: show last 4 digits
    public static String maskPhone(String phone) {
        if (phone == null || phone.length() < 4) return "****";
        return "***-***-" + phone.substring(phone.length() - 4);
    }

    // Generic: show first and last char, mask the rest
    public static String maskGeneric(String value) {
        if (value == null || value.length() <= 2) return "***";
        return value.charAt(0) + "*".repeat(value.length() - 2)
                + value.charAt(value.length() - 1);
    }
}
```

### Encryption at Rest

**Kafka Broker Configuration for Encryption at Rest:**

```properties
# Option 1: Filesystem-level encryption (recommended — transparent to Kafka)
# Use LUKS (Linux) or AWS EBS encryption for the Kafka data directory.

# Option 2: Kafka-level encryption (Confluent Enterprise feature)
# confluent.security.encryption.enabled=true
# confluent.security.encryption.kms.type=aws-kms
# confluent.security.encryption.kms.key.id=arn:aws:kms:us-east-1:123456:key/abc-123

# For most deployments: Use filesystem encryption + field-level encryption for PII
# This provides defense in depth without Kafka performance overhead
```

---

## Production Scenario

### Financial Trading Platform

**Company:** Online brokerage handling 100,000+ trades per day.

**Requirements:**
- All API traffic must be encrypted (SEC/FINRA regulations).
- Trade submissions must be authenticated and rate-limited.
- Credit card data in funding events must be encrypted at the field level.
- All API calls must be audit-logged with user identity.
- Admin APIs for Kafka must require MFA.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                 TRADING PLATFORM SECURITY ARCHITECTURE                    │
│                                                                          │
│  Trader ──HTTPS──> WAF ──> API GW ──> Trade Service ──mTLS──> Kafka     │
│                     │        │              │                    │        │
│                     │        │              │                    │        │
│                  DDoS     JWT           Rate          ACLs +    │        │
│                  protection validation  limiting      encryption │        │
│                     │        │              │                    │        │
│                     │        │              │                    │        │
│              Block >1000  Verify       100 trades/  Trades only  │        │
│              req/s per IP  audience     min per user to trade-*  │        │
│                            = trading-api              topics     │        │
│                                                                          │
│  Security Layers Applied:                                                │
│  1. WAF: DDoS protection, IP reputation, geo-blocking                    │
│  2. TLS 1.3: All traffic encrypted in transit                            │
│  3. JWT: User authentication + role claims                               │
│  4. Rate limiting: Per-user, tier-based                                  │
│  5. Input validation: Trade params validated before Kafka                │
│  6. Field encryption: Account numbers, SSN encrypted in messages         │
│  7. Kafka ACLs: Service-level access control                             │
│  8. Kafka mTLS: Service authentication to broker                         │
│  9. Encryption at rest: EBS encryption for Kafka data                    │
│  10. Audit logging: Every API call logged with user context              │
└──────────────────────────────────────────────────────────────────────────┘
```

**Metrics tracked:**
- Authentication failure rate: < 0.5% (alert above)
- Rate limit hit rate: < 2% of users (adjust limits if higher)
- Field encryption latency: < 0.5ms per field (AES-256-GCM)
- Average API-to-Kafka latency: 8ms (including all security layers)

---

## Complete Secure API Example

Putting it all together — a fully secured API endpoint:

```java
package com.example.api.controller;

import com.example.api.dto.TradeRequest;
import com.example.api.kafka.SecureKafkaProducer;
import com.example.api.security.FieldEncryptionService;
import com.example.api.security.PiiMasker;
import com.example.api.validation.JsonSchemaValidator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.ValidationMessage;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Fully secured trade submission endpoint.
 *
 * Security layers applied:
 * 1. HTTPS (transport security)
 * 2. JWT authentication (via filter)
 * 3. Rate limiting (via filter)
 * 4. Role-based authorization (@PreAuthorize)
 * 5. Input validation (@Valid)
 * 6. Schema validation (JsonSchemaValidator)
 * 7. Message size limit check
 * 8. PII encryption (FieldEncryptionService)
 * 9. Audit logging
 * 10. Kafka ACLs + mTLS (at the producer level)
 */
@RestController
@RequestMapping("/api/trades")
public class SecureTradeController {

    private static final Logger log = LoggerFactory.getLogger(SecureTradeController.class);
    private static final int MAX_MESSAGE_BYTES = 900_000;

    private final SecureKafkaProducer producer;
    private final FieldEncryptionService fieldEncryption;
    private final JsonSchemaValidator schemaValidator;
    private final ObjectMapper objectMapper;

    public SecureTradeController(SecureKafkaProducer producer,
                                  FieldEncryptionService fieldEncryption,
                                  JsonSchemaValidator schemaValidator,
                                  ObjectMapper objectMapper) {
        this.producer = producer;
        this.fieldEncryption = fieldEncryption;
        this.schemaValidator = schemaValidator;
        this.objectMapper = objectMapper;
    }

    @PostMapping
    @PreAuthorize("hasRole('TRADE_SUBMIT')")
    public ResponseEntity<?> submitTrade(
            @AuthenticationPrincipal String userId,
            @Valid @RequestBody TradeRequest request,
            @RequestHeader("X-Request-ID") String requestId) throws Exception {

        String tradeId = UUID.randomUUID().toString();

        // --- Layer 5: Schema Validation ---
        var tradeEvent = Map.of(
                "tradeId", tradeId,
                "userId", userId,
                "symbol", request.symbol(),
                "side", request.side(),
                "quantity", request.quantity(),
                "price", request.price().toString(),
                "accountNumber", fieldEncryption.encrypt(request.accountNumber()),
                "requestId", requestId,
                "submittedAt", Instant.now().toString()
        );

        String eventJson = objectMapper.writeValueAsString(tradeEvent);

        Set<ValidationMessage> errors = schemaValidator.validate("TRADE_SUBMITTED", eventJson);
        if (!errors.isEmpty()) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Schema validation failed",
                    "details", errors.stream().map(ValidationMessage::getMessage).toList()
            ));
        }

        // --- Layer 6: Message Size Check ---
        if (eventJson.getBytes().length > MAX_MESSAGE_BYTES) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Payload too large"
            ));
        }

        // --- Layer 7: Produce to Kafka (with identity headers) ---
        producer.sendSecure("trades-submitted", userId, "TRADE_SUBMITTED", eventJson);

        // --- Layer 8: Audit Log (with masked PII) ---
        log.info("AUDIT: Trade {} submitted by user '{}' | {} {} {} @ {} | account: {}",
                tradeId, userId, request.side(), request.quantity(), request.symbol(),
                request.price(), PiiMasker.maskGeneric(request.accountNumber()));

        return ResponseEntity.accepted().body(Map.of(
                "tradeId", tradeId,
                "status", "SUBMITTED",
                "requestId", requestId
        ));
    }
}
```

---

## Configuration Reference

**Complete application.yml for a Secure Kafka API Service:**

```yaml
server:
  port: 8443
  ssl:
    enabled: true
    key-store: ${API_KEYSTORE_PATH}
    key-store-password: ${API_KEYSTORE_PASSWORD}
    key-store-type: PKCS12
    protocol: TLS
    enabled-protocols: TLSv1.3

spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS}
    security:
      protocol: SSL
    ssl:
      key-store-location: ${KAFKA_KEYSTORE_PATH}
      key-store-password: ${KAFKA_KEYSTORE_PASSWORD}
      trust-store-location: ${KAFKA_TRUSTSTORE_PATH}
      trust-store-password: ${KAFKA_TRUSTSTORE_PASSWORD}
    producer:
      acks: all
      retries: 3
      properties:
        enable.idempotence: true
        max.request.size: 1048576  # 1 MB max message size

jwt:
  public-key-path: ${JWT_PUBLIC_KEY_PATH}
  issuer: ${JWT_ISSUER}

encryption:
  field-key: ${FIELD_ENCRYPTION_KEY}  # Base64-encoded 256-bit key

rate-limit:
  requests-per-minute: 100
  burst: 20
```

---

## Common Mistakes

### Mistake 1: Topic Name from User Input

```java
// CATASTROPHIC: User controls topic name
@PostMapping("/events/{topic}")
public void send(@PathVariable String topic, @RequestBody String data) {
    kafkaTemplate.send(topic, data);  // POST /events/__consumer_offsets → disaster
}

// FIX: Hardcode topics or use a strict whitelist
kafkaTemplate.send("orders-topic", data);  // Topic never comes from user input
```

### Mistake 2: No Rate Limiting on Kafka Producer APIs

```
Without rate limiting:
  1 malicious client → 100,000 requests/second
  → 100,000 Kafka produce calls/second
  → Broker out of memory → Cluster-wide outage

With rate limiting:
  1 malicious client → 100 requests/minute (capped)
  → Normal Kafka load → Cluster healthy
```

### Mistake 3: Logging PII in Plaintext

```java
// WRONG: PII in logs
log.info("Order created: user={}, creditCard={}, ssn={}",
        userId, creditCard, ssn);
// This ends up in log files, SIEM systems, ELK stacks → data breach

// RIGHT: Mask PII
log.info("Order created: user={}, creditCard={}, ssn={}",
        userId, PiiMasker.maskCreditCard(creditCard), PiiMasker.maskSsn(ssn));
// Output: Order created: user=john, creditCard=****-****-****-4242, ssn=***-**-1234
```

### Mistake 4: Not Validating Message Size

```java
// WRONG: No size check
kafkaTemplate.send("topic", largePayload);
// If payload > broker's max.message.bytes → RecordTooLargeException
// The error is confusing and happens asynchronously

// RIGHT: Check before sending
if (payload.getBytes().length > MAX_SAFE_SIZE) {
    throw new PayloadTooLargeException("Message exceeds maximum size");
}
kafkaTemplate.send("topic", payload);
```

### Mistake 5: Same Encryption Key for All Fields

```java
// WRONG: One key to rule them all
encrypt(creditCard, masterKey);
encrypt(ssn, masterKey);
encrypt(address, masterKey);
// If masterKey is compromised, ALL data is exposed

// RIGHT: Different keys for different data classifications
encrypt(creditCard, paymentKey);   // PCI DSS scope
encrypt(ssn, piiKey);              // GDPR/CCPA scope
encrypt(address, generalKey);      // Lower classification
```

---

## Performance Considerations

| Security Layer | Latency Impact | CPU Impact | Memory Impact |
|---------------|----------------|------------|---------------|
| TLS 1.3 (HTTPS) | +1-2ms (first request, then 0 with keep-alive) | Low (AES-NI hardware acceleration) | ~10KB per connection |
| JWT Validation | +0.3ms (RSA-2048 signature verification) | Low | JWKS cache: ~10KB |
| Rate Limiting | +0.01ms (in-memory token bucket) | Negligible | ~200 bytes per user |
| Input Validation | +0.1ms (JSON parsing + validation) | Low | Negligible |
| Schema Validation | +0.5ms (JSON Schema validation) | Medium | Schema cache: ~50KB |
| Field Encryption | +0.3ms per field (AES-256-GCM) | Medium (mitigated by AES-NI) | ~1KB per operation |
| Kafka mTLS | +3ms (connection setup, amortized to ~0) | Low | ~50KB per connection |

**Total overhead: ~5ms per request** (one-time costs amortized over keep-alive connections).

**Optimization tips:**
1. **Use HTTP/2 keep-alive** — TLS handshake cost is paid once per connection.
2. **Cache JWKS response** — Don't fetch public keys on every request.
3. **Batch field encryption** — Encrypt multiple fields in a single cipher context.
4. **Use AES-NI** — Modern CPUs accelerate AES in hardware; ensure your JVM leverages it.
5. **Pre-compile JSON schemas** — Load and compile schemas at startup, not per request.

---

## Edge Cases

1. **Large file uploads to Kafka:** If an API accepts file uploads that are published to Kafka, implement chunked upload with per-chunk validation. Never send files > 1MB directly to Kafka; use a blob store (S3) and publish the reference URL to Kafka.

2. **WebSocket-to-Kafka bridge:** If your API uses WebSockets for real-time data (e.g., live trades), apply the same authentication (JWT in the WebSocket handshake) and rate limiting (per-message throttle) as HTTP APIs.

3. **Batch API endpoints:** An endpoint that accepts 100 events in a single request should validate all 100 before producing any. Partial production (50 succeed, 50 fail) leaves the system in an inconsistent state.

4. **GraphQL over Kafka:** If using GraphQL mutations that produce to Kafka, ensure the resolver validates input at the GraphQL level (custom scalars, input validation directives) before the Kafka producer is invoked.

5. **API versioning and Kafka schema evolution:** When an API version changes (v1 → v2) and the event schema changes, ensure backward compatibility. The v2 API should produce events that v1 consumers can still read, or use a new topic.

---

## Best Practices

1. **Never derive topic names from user input** — Hardcode topics or use a strict whitelist.

2. **Validate everything at the API boundary** — Bean validation, schema validation, size limits. Once data is in Kafka, it's there permanently.

3. **Encrypt PII before Kafka** — Use field-level encryption for sensitive data. Don't rely solely on Kafka's encryption at rest.

4. **Rate limit based on user identity** — Not just IP address. Use JWT claims to identify the user.

5. **Use HTTPS (TLS 1.3) everywhere** — No exceptions, not even internal APIs.

6. **Audit log every API call** — Include user identity, action, resource, and timestamp. Send audit events to an immutable Kafka topic.

7. **Separate admin APIs** — Use a different port, require additional authentication (MFA), and restrict to a small set of users.

8. **Test security controls** — Include penetration testing, authorization bypass tests, and rate limit tests in your CI/CD pipeline.

9. **Monitor for anomalies** — Sudden spikes in API calls, unusual topics being accessed, high error rates — all indicate potential attacks.

10. **Defense in depth** — Never rely on a single security layer. Each layer catches what others miss.

---

## Comparison

### Security Approach Comparison for Kafka APIs

| Approach | What It Protects | Enforcement Point | Complexity |
|----------|-----------------|-------------------|------------|
| TLS/HTTPS | Data in transit | Network layer | Low |
| JWT Authentication | Identity verification | API Gateway/Filter | Medium |
| Rate Limiting | Availability (DoS prevention) | API Filter | Low |
| Input Validation | Data integrity | Controller/DTO | Low |
| Schema Validation | Contract conformance | Service layer | Medium |
| Topic Whitelisting | Kafka internal topics | Producer layer | Low |
| Field Encryption | Data confidentiality at rest | Service layer | Medium |
| Kafka ACLs | Service-level access | Kafka broker | Medium |
| mTLS | Service authentication | Kafka broker | High |
| OPA Policies | Context-aware authorization | Kafka broker plugin | High |

**Minimum viable security (start here):**
1. HTTPS + JWT + Input Validation + Kafka ACLs

**Production-grade security (target):**
All of the above + Rate Limiting + Field Encryption + Schema Validation

**Regulated industry security (finance, healthcare):**
All of the above + OPA + Audit Logging + Field Encryption + mTLS

---

## Interview Questions

### Q1: How would you prevent a Kafka "poison pill" attack through an API endpoint?

**Answer:** A poison pill is a malformed message that causes consumers to crash repeatedly. Prevention strategy:

1. **API-level validation:** Use Jakarta Bean Validation (`@Valid`, `@NotNull`, `@Size`) to reject obviously invalid inputs before they reach Kafka.

2. **Schema validation:** Validate the serialized message against a JSON Schema or Avro schema before producing. This catches structural issues that bean validation misses.

3. **Message size limits:** Reject messages that exceed a configurable maximum size (e.g., 900KB, below Kafka's `max.message.bytes`).

4. **Type safety:** Use strongly-typed DTOs, never produce raw `String` or `Object` payloads.

5. **Consumer-side defense:** Even with API validation, consumers should have dead-letter topic handling for any message that fails deserialization. This is the safety net.

The key insight is that validation is cheapest at the API boundary and most expensive (and dangerous) at the consumer.

---

### Q2: Explain how you would implement end-to-end encryption for Kafka messages containing PII.

**Answer:** End-to-end encryption means only the producer and authorized consumer can read the data — not the Kafka broker, not ops engineers, not log aggregation systems.

**Implementation:**

1. **Key management:** Use AWS KMS, HashiCorp Vault, or Azure Key Vault. Generate a Data Encryption Key (DEK) for each data classification (PII, financial, general).

2. **Producer-side encryption (at the API layer):**
   ```
   API receives request with PII fields
   → Validate input
   → Encrypt PII fields with DEK (AES-256-GCM)
   → Produce to Kafka (PII fields are ciphertext)
   ```

3. **Kafka broker sees:**
   ```json
   {
     "orderId": "abc-123",
     "userId": "user-456",
     "creditCard": "AQrK4x8B...encrypted...base64==",
     "item": "laptop"
   }
   ```
   Non-sensitive fields (orderId, item) are readable for routing/filtering. Sensitive fields are encrypted.

4. **Consumer-side decryption:**
   Only consumers with access to the DEK can decrypt. Analytics consumers that don't need PII process the non-encrypted fields.

5. **Key rotation:** When rotating DEKs, use envelope encryption. Encrypt the DEK with a Key Encryption Key (KEK). Rotate the KEK; re-encrypt the DEK, not all messages.

---

### Q3: A developer argues that rate limiting is unnecessary because Kafka can handle millions of messages per second. What's your response?

**Answer:** Kafka's throughput capacity is irrelevant to the API rate limiting question. Here's why:

1. **Protection scope:** Rate limiting protects the entire pipeline, not just Kafka. The API server, input validation, schema validation, encryption, and producer all consume resources per request.

2. **Consumer capacity:** Even if Kafka can ingest 1M messages/second, if the consumer can only process 10,000/second, the lag will grow indefinitely, leading to stale data and potential OOM in the consumer.

3. **Cost:** In cloud Kafka (Confluent Cloud, AWS MSK), you pay per GB ingested. An unrate-limited API is a direct cost vulnerability. A single bad actor could generate a $10,000 bill overnight.

4. **Data quality:** A flood of requests often indicates abuse, not legitimate traffic. Rate limiting forces proper batch API design for high-volume use cases.

5. **Fairness:** Without rate limiting, one aggressive client can starve others. The Kafka producer is a shared resource.

**Bottom line:** Rate limiting is about protecting the system's resources and ensuring fair access — Kafka's raw throughput is just one component.

---

### Q4: How would you secure a WebSocket-to-Kafka bridge for real-time event streaming?

**Answer:**

1. **Authentication at handshake:**
   ```
   Client → WebSocket upgrade request with Authorization: Bearer <JWT>
   Server → Validate JWT during the WS handshake
   Server → Reject connection if JWT is invalid
   ```

2. **Per-message validation:** Unlike HTTP APIs where each request is independently authenticated, WebSocket connections are long-lived. Validate each incoming WS message:
   - Check message format/schema
   - Enforce rate limiting per WebSocket connection
   - Reject oversized messages

3. **Token refresh:** JWTs expire during the WS connection. Implement a token refresh protocol:
   ```
   Client → WS message: { "type": "REFRESH_TOKEN", "token": "new-jwt" }
   Server → Validate new JWT, update connection context
   ```

4. **Kafka production:** Each valid WS message is produced to Kafka with the user's identity in headers (same as HTTP API approach).

5. **Connection limits:** Limit the number of concurrent WS connections per user and globally to prevent resource exhaustion.

---

### Q5: Compare field-level encryption vs topic-level encryption vs broker-level encryption at rest for Kafka.

**Answer:**

| Aspect | Field-Level Encryption | Topic-Level Encryption | Broker-Level Encryption at Rest |
|--------|----------------------|----------------------|-------------------------------|
| What's encrypted | Specific fields within a message | Entire message value | All data on disk |
| Who can read unencrypted data | Only services with the field key | Only services with the topic key | Anyone with broker access can read in-memory data |
| Performance impact | ~0.3ms per field | ~0.5ms per message | Near zero (hardware accelerated) |
| Kafka Streams compatible | Yes (non-encrypted fields can be processed) | No (must decrypt to process) | Yes (transparent) |
| Protects against | Unauthorized topic access, data breach, insider threat | Same as field-level, broader scope | Disk theft, decommissioned hardware |
| Key management complexity | High (per-field or per-classification keys) | Medium (per-topic keys) | Low (one key per volume/cluster) |
| **Recommendation** | Use for PII/sensitive fields | Use for highly sensitive topics | Always enable as baseline |

**Best practice:** Use all three:
1. Broker-level encryption at rest (baseline, always on).
2. Field-level encryption for PII fields (GDPR, HIPAA compliance).
3. Topic-level encryption for highly classified data (optional, niche use case).

# Gateway-Level Authentication Using JWT in Kafka Systems

## Table of Contents

- [Introduction](#introduction)
- [Learning Objectives](#learning-objectives)
- [The Problem: Unauthenticated Access to Kafka-Backed Services](#the-problem)
- [How JWT Authentication Works](#how-jwt-authentication-works)
- [Architecture Overview](#architecture-overview)
- [Step-by-Step Flow](#step-by-step-flow)
- [Implementation: Spring Boot API Gateway with JWT](#implementation)
  - [1. JWT Token Generation Service](#1-jwt-token-generation-service)
  - [2. JWT Validation Filter at the Gateway](#2-jwt-validation-filter-at-the-gateway)
  - [3. Propagating Identity into Kafka Messages](#3-propagating-identity-into-kafka-messages)
  - [4. Consumer-Side Identity Verification](#4-consumer-side-identity-verification)
- [Production Scenario: E-Commerce Order Pipeline](#production-scenario)
- [Configuration Reference](#configuration-reference)
- [Common Mistakes](#common-mistakes)
- [Performance Considerations](#performance-considerations)
- [Edge Cases](#edge-cases)
- [Best Practices](#best-practices)
- [Comparison: JWT vs API Keys vs OAuth2 Opaque Tokens](#comparison)
- [Interview Questions](#interview-questions)

---

## Introduction

In a microservices architecture backed by Apache Kafka, a gateway is the front door through which all external requests enter. Without proper authentication at this layer, any client can produce events or trigger downstream Kafka workflows, opening the system to abuse, data corruption, and unauthorized access.

**JWT (JSON Web Token)** is the industry-standard mechanism for stateless authentication at the API gateway. A JWT encodes the caller's identity and permissions into a cryptographically signed token that downstream services — including Kafka producers — can verify without calling back to a centralized auth server on every request.

This document covers how to implement JWT-based authentication at the gateway layer, propagate authenticated identity into Kafka messages, and verify that identity on the consumer side.

---

## Learning Objectives

After reading this document, you will be able to:

1. Explain why gateway-level JWT authentication is critical for Kafka-backed microservices.
2. Implement a JWT issuance and validation pipeline using Spring Boot and Spring Security.
3. Propagate authenticated user context into Kafka message headers.
4. Validate identity on the consumer side to prevent spoofed messages.
5. Avoid common pitfalls like token leakage, clock skew, and missing audience validation.

---

## The Problem

Consider a system where an HTTP API receives order requests and publishes them to a Kafka topic:

```
  Client ──HTTP POST──> Order Service ──produce──> orders-topic ──consume──> Payment Service
```

**Without gateway authentication:**

- Any client can call the Order Service API.
- Malicious actors can flood `orders-topic` with fake orders.
- There is no way to trace which user created which event.
- Downstream consumers (Payment Service) blindly trust all messages.

**The core problem:** Kafka itself has no concept of "who sent this HTTP request." Authentication must happen before messages ever reach Kafka.

---

## How JWT Authentication Works

### What is a JWT?

A JWT is a compact, URL-safe token with three Base64-encoded parts separated by dots:

```
eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyMTIzIiwicm9sZXMiOlsiT1JERVJfV1JJVEUiXSwiZXhwIjoxNzE5MDAwMDAwfQ.SIGNATURE
|______ HEADER ______|._____________ PAYLOAD _______________|.__ SIGNATURE __|
```

**Header**: Algorithm + token type
**Payload (Claims)**: User identity, roles, expiration, issuer
**Signature**: Cryptographic proof that the token has not been tampered with

### Symmetric vs Asymmetric Signing

| Aspect | Symmetric (HMAC-SHA256) | Asymmetric (RSA / ECDSA) |
|--------|------------------------|--------------------------|
| Key setup | Single shared secret | Private key signs, public key verifies |
| Use case | Single service, internal APIs | Multi-service, gateway pattern |
| Security | Secret must be shared with all verifiers | Only issuer holds private key |
| Recommendation | Development/testing | **Production** |

**For Kafka gateway architectures, always use asymmetric signing** so that the gateway and downstream services can verify tokens without possessing the private key.

---

## Architecture Overview

```
                          ┌──────────────────────────────────────────────────────────────┐
                          │                    INTERNAL NETWORK                           │
                          │                                                              │
  ┌─────────┐   HTTPS    │  ┌──────────┐    ┌──────────────┐    ┌───────────────────┐   │
  │  Client  │───────────>│  │  API      │───>│ Order        │───>│  Kafka Cluster    │   │
  │  (Mobile │  + JWT     │  │  Gateway  │    │ Service      │    │  ┌─────────────┐  │   │
  │   / Web) │            │  │  (Spring  │    │ (Producer)   │    │  │orders-topic │  │   │
  └─────────┘             │  │   Cloud)  │    │              │    │  └──────┬──────┘  │   │
                          │  └────┬─────┘    └──────────────┘    │         │         │   │
       ┌─────────┐        │       │                               │         ▼         │   │
       │  Auth   │<───────│───────┘ Validate JWT                  │  ┌─────────────┐  │   │
       │  Server │        │         (public key)                  │  │  Payment     │  │   │
       │ (Keycloak│       │                                       │  │  Service     │  │   │
       │  / custom)│      │                                       │  │  (Consumer)  │  │   │
       └─────────┘        │                                       │  └─────────────┘  │   │
                          │                                       └───────────────────┘   │
                          └──────────────────────────────────────────────────────────────┘
```

**Flow:**
1. Client authenticates with the Auth Server and receives a JWT.
2. Client sends HTTP requests to the API Gateway with `Authorization: Bearer <JWT>`.
3. The Gateway validates the JWT signature using the Auth Server's public key (no round-trip needed).
4. Valid requests are forwarded to the Order Service with the authenticated user context.
5. The Order Service injects user identity into Kafka message headers before producing.
6. The Payment Service (consumer) reads and optionally re-verifies the identity from headers.

---

## Step-by-Step Flow

```
Step 1: Client → Auth Server
        POST /auth/token { username, password }
        ← 200 OK { "access_token": "eyJ..." , "expires_in": 3600 }

Step 2: Client → API Gateway
        POST /api/orders  
        Header: Authorization: Bearer eyJ...
        Body: { "item": "laptop", "qty": 1 }

Step 3: Gateway validates JWT
        - Decode header → find algorithm (RS256)
        - Fetch public key from Auth Server's JWKS endpoint (cached)
        - Verify signature
        - Check expiration (exp claim)
        - Check audience (aud claim)
        - Check issuer (iss claim)
        ✅ Token valid → forward request
        ❌ Token invalid → 401 Unauthorized

Step 4: Order Service receives authenticated request
        - Extracts user ID from SecurityContext
        - Creates Kafka message:
          Key:     user123
          Value:   { "item": "laptop", "qty": 1, "userId": "user123" }
          Headers: X-Authenticated-User: user123
                   X-User-Roles: ORDER_WRITE
                   X-Auth-Timestamp: 1719000000

Step 5: Payment Service consumes message
        - Reads X-Authenticated-User header
        - Validates the user exists (optional)
        - Processes payment for user123
```

---

## Implementation

### 1. JWT Token Generation Service

This is your Auth Server endpoint that issues JWTs after validating credentials.

**Dependencies (pom.xml):**

```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-security</artifactId>
    </dependency>
    <dependency>
        <groupId>io.jsonwebtoken</groupId>
        <artifactId>jjwt-api</artifactId>
        <version>0.12.5</version>
    </dependency>
    <dependency>
        <groupId>io.jsonwebtoken</groupId>
        <artifactId>jjwt-impl</artifactId>
        <version>0.12.5</version>
        <scope>runtime</scope>
    </dependency>
    <dependency>
        <groupId>io.jsonwebtoken</groupId>
        <artifactId>jjwt-jackson</artifactId>
        <version>0.12.5</version>
        <scope>runtime</scope>
    </dependency>
</dependencies>
```

**RSA Key Pair Generation (run once):**

```bash
# Generate RSA private key (2048-bit minimum, 4096-bit recommended)
openssl genrsa -out private.pem 4096

# Extract public key
openssl rsa -in private.pem -pubout -out public.pem

# Convert to PKCS8 format for Java
openssl pkcs8 -topk8 -inform PEM -outform PEM -nocrypt -in private.pem -out private-pkcs8.pem
```

**JwtTokenProvider.java:**

```java
package com.example.auth.security;

import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.UUID;

@Component
public class JwtTokenProvider {

    private final PrivateKey privateKey;
    private final PublicKey publicKey;
    private final long expirationMs;
    private final String issuer;

    public JwtTokenProvider(
            @Value("${jwt.private-key-path}") String privateKeyPath,
            @Value("${jwt.public-key-path}") String publicKeyPath,
            @Value("${jwt.expiration-ms:3600000}") long expirationMs,
            @Value("${jwt.issuer:kafka-auth-server}") String issuer) throws Exception {

        this.privateKey = loadPrivateKey(privateKeyPath);
        this.publicKey = loadPublicKey(publicKeyPath);
        this.expirationMs = expirationMs;
        this.issuer = issuer;
    }

    /**
     * Generate a JWT token for an authenticated user.
     *
     * WHY we include specific claims:
     * - sub: Uniquely identifies the user across all services
     * - roles: Downstream services use this for authorization without DB calls
     * - iss: Consumers verify the token came from a trusted auth server
     * - aud: Prevents tokens meant for one service from being used on another
     * - jti: Enables token revocation via a blacklist
     */
    public String generateToken(String userId, List<String> roles, String audience) {
        Instant now = Instant.now();

        return Jwts.builder()
                .id(UUID.randomUUID().toString())           // jti — unique token ID
                .subject(userId)                             // sub — who this token is for
                .issuer(issuer)                              // iss — who issued the token
                .audience().add(audience).and()              // aud — intended recipient service
                .claim("roles", roles)                       // custom claim — user's roles
                .issuedAt(Date.from(now))                    // iat — when the token was issued
                .expiration(Date.from(now.plusMillis(expirationMs)))  // exp — when it expires
                .signWith(privateKey, Jwts.SIG.RS256)        // sign with RSA-256
                .compact();
    }

    /**
     * Validate and parse a JWT token.
     * Returns the claims if valid; throws exception if invalid/expired.
     */
    public io.jsonwebtoken.Claims validateToken(String token) {
        return Jwts.parser()
                .verifyWith(publicKey)
                .requireIssuer(issuer)
                .build()
                .parseSignedClaims(token)
                .getPayload();
    }

    private PrivateKey loadPrivateKey(String path) throws Exception {
        String keyContent = new String(Files.readAllBytes(Paths.get(path)))
                .replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "")
                .replaceAll("\\s", "");
        byte[] decoded = Base64.getDecoder().decode(keyContent);
        return KeyFactory.getInstance("RSA")
                .generatePrivate(new PKCS8EncodedKeySpec(decoded));
    }

    private PublicKey loadPublicKey(String path) throws Exception {
        String keyContent = new String(Files.readAllBytes(Paths.get(path)))
                .replace("-----BEGIN PUBLIC KEY-----", "")
                .replace("-----END PUBLIC KEY-----", "")
                .replaceAll("\\s", "");
        byte[] decoded = Base64.getDecoder().decode(keyContent);
        return KeyFactory.getInstance("RSA")
                .generatePublic(new X509EncodedKeySpec(decoded));
    }
}
```

**AuthController.java — Token Issuance Endpoint:**

```java
package com.example.auth.controller;

import com.example.auth.security.JwtTokenProvider;
import com.example.auth.service.UserService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/auth")
public class AuthController {

    private final JwtTokenProvider jwtTokenProvider;
    private final UserService userService;

    public AuthController(JwtTokenProvider jwtTokenProvider, UserService userService) {
        this.jwtTokenProvider = jwtTokenProvider;
        this.userService = userService;
    }

    @PostMapping("/token")
    public ResponseEntity<Map<String, Object>> login(@RequestBody LoginRequest request) {

        // Step 1: Validate credentials against your user store
        var user = userService.authenticate(request.username(), request.password());
        if (user == null) {
            return ResponseEntity.status(401)
                    .body(Map.of("error", "Invalid credentials"));
        }

        // Step 2: Generate JWT with the user's roles
        String token = jwtTokenProvider.generateToken(
                user.getId(),
                user.getRoles(),       // e.g., ["ORDER_WRITE", "ORDER_READ"]
                "order-service"        // audience — the service this token is for
        );

        // Step 3: Return token with metadata
        return ResponseEntity.ok(Map.of(
                "access_token", token,
                "token_type", "Bearer",
                "expires_in", 3600
        ));
    }

    public record LoginRequest(String username, String password) {}
}
```

---

### 2. JWT Validation Filter at the Gateway

The API Gateway intercepts every request, extracts the JWT from the `Authorization` header, and validates it before forwarding.

**JwtAuthenticationFilter.java:**

```java
package com.example.gateway.filter;

import com.example.gateway.security.JwtTokenValidator;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;

/**
 * Gateway-level JWT filter.
 *
 * WHY OncePerRequestFilter:
 * - Guarantees this filter runs exactly once per request, even if the
 *   request is forwarded internally (e.g., error page).
 *
 * WHY we set SecurityContext:
 * - Downstream Spring Security filters and controllers can access
 *   the authenticated user via SecurityContextHolder.getContext().
 */
@Component
public class JwtAuthenticationFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(JwtAuthenticationFilter.class);
    private static final String AUTH_HEADER = "Authorization";
    private static final String BEARER_PREFIX = "Bearer ";

    private final JwtTokenValidator tokenValidator;

    public JwtAuthenticationFilter(JwtTokenValidator tokenValidator) {
        this.tokenValidator = tokenValidator;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {

        String authHeader = request.getHeader(AUTH_HEADER);

        // No token present — let Spring Security handle as anonymous
        if (authHeader == null || !authHeader.startsWith(BEARER_PREFIX)) {
            filterChain.doFilter(request, response);
            return;
        }

        String token = authHeader.substring(BEARER_PREFIX.length());

        try {
            // Validate token signature, expiration, issuer, audience
            Claims claims = tokenValidator.validate(token);

            String userId = claims.getSubject();
            @SuppressWarnings("unchecked")
            List<String> roles = claims.get("roles", List.class);

            // Convert roles to Spring Security authorities
            List<SimpleGrantedAuthority> authorities = roles.stream()
                    .map(role -> new SimpleGrantedAuthority("ROLE_" + role))
                    .toList();

            // Set authentication in the SecurityContext
            var authentication = new UsernamePasswordAuthenticationToken(
                    userId,       // principal — the user ID
                    null,         // credentials — not needed after authentication
                    authorities   // granted authorities for authorization checks
            );

            SecurityContextHolder.getContext().setAuthentication(authentication);

            log.debug("Authenticated user '{}' with roles {} for {} {}",
                    userId, roles, request.getMethod(), request.getRequestURI());

        } catch (JwtException e) {
            // Invalid/expired/tampered token
            log.warn("JWT validation failed for {} {}: {}",
                    request.getMethod(), request.getRequestURI(), e.getMessage());

            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType("application/json");
            response.getWriter().write("""
                    {"error": "Invalid or expired token", "code": "AUTH_001"}
                    """);
            return;  // Stop the filter chain — do NOT forward the request
        }

        filterChain.doFilter(request, response);
    }

    /**
     * Skip JWT validation for public endpoints.
     */
    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path.startsWith("/auth/")
                || path.startsWith("/actuator/health")
                || path.equals("/public/status");
    }
}
```

**SecurityConfig.java — Wiring the Filter:**

```java
package com.example.gateway.config;

import com.example.gateway.filter.JwtAuthenticationFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

@Configuration
@EnableWebSecurity
public class SecurityConfig {

    private final JwtAuthenticationFilter jwtFilter;

    public SecurityConfig(JwtAuthenticationFilter jwtFilter) {
        this.jwtFilter = jwtFilter;
    }

    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        return http
                // Stateless — no server-side sessions (JWT is the session)
                .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))

                // Disable CSRF — not needed for stateless JWT-based APIs
                .csrf(csrf -> csrf.disable())

                // Authorization rules
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/auth/**").permitAll()
                        .requestMatchers("/actuator/health").permitAll()
                        .requestMatchers("/api/orders/**").hasRole("ORDER_WRITE")
                        .requestMatchers("/api/payments/**").hasRole("PAYMENT_READ")
                        .anyRequest().authenticated()
                )

                // Insert JWT filter before Spring's default auth filter
                .addFilterBefore(jwtFilter, UsernamePasswordAuthenticationFilter.class)

                .build();
    }
}
```

---

### 3. Propagating Identity into Kafka Messages

Once the gateway has authenticated the user, the producing service must stamp that identity onto every Kafka message so consumers know who originated the event.

**AuthenticatedKafkaProducer.java:**

```java
package com.example.orders.kafka;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.stream.Collectors;

/**
 * Produces Kafka messages enriched with the authenticated user's identity.
 *
 * WHY put identity in headers (not the value):
 * - Headers are metadata — they travel with the message without polluting the business payload.
 * - Consumers can inspect headers without deserializing the full message value.
 * - Standardizes identity propagation across all topics and services.
 *
 * WHY not put the raw JWT in the header:
 * - JWTs are large (1-2 KB) — this inflates every message.
 * - JWTs expire — by the time a consumer reads the message (minutes/hours later),
 *   the token may be expired, causing false validation failures.
 * - The gateway already validated the JWT — downstream services trust the gateway.
 */
@Component
public class AuthenticatedKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(AuthenticatedKafkaProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    public AuthenticatedKafkaProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Send a message to Kafka with the authenticated user's identity in headers.
     *
     * @param topic   Kafka topic name
     * @param key     Message key (e.g., user ID for partition affinity)
     * @param value   Serialized message value (JSON)
     */
    public void sendAuthenticated(String topic, String key, String value) {

        Authentication auth = SecurityContextHolder.getContext().getAuthentication();

        if (auth == null || !auth.isAuthenticated()) {
            throw new SecurityException("Cannot produce Kafka message: no authenticated user in context");
        }

        String userId = auth.getName();
        String roles = auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .collect(Collectors.joining(","));

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

        // Stamp identity headers
        record.headers().add(new RecordHeader(
                "X-Authenticated-User",
                userId.getBytes(StandardCharsets.UTF_8)));

        record.headers().add(new RecordHeader(
                "X-User-Roles",
                roles.getBytes(StandardCharsets.UTF_8)));

        record.headers().add(new RecordHeader(
                "X-Auth-Timestamp",
                Instant.now().toString().getBytes(StandardCharsets.UTF_8)));

        record.headers().add(new RecordHeader(
                "X-Source-Service",
                "order-service".getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send authenticated message to topic '{}' for user '{}'",
                        topic, userId, ex);
            } else {
                log.info("Sent message to topic '{}' partition {} offset {} for user '{}'",
                        topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        userId);
            }
        });
    }
}
```

**OrderController.java — Using the Authenticated Producer:**

```java
package com.example.orders.controller;

import com.example.orders.kafka.AuthenticatedKafkaProducer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final AuthenticatedKafkaProducer producer;
    private final ObjectMapper objectMapper;

    public OrderController(AuthenticatedKafkaProducer producer, ObjectMapper objectMapper) {
        this.producer = producer;
        this.objectMapper = objectMapper;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(
            @AuthenticationPrincipal String userId,
            @RequestBody OrderRequest request) throws Exception {

        String orderId = UUID.randomUUID().toString();

        // Build order event
        var orderEvent = Map.of(
                "orderId", orderId,
                "userId", userId,
                "item", request.item(),
                "quantity", request.quantity(),
                "createdAt", Instant.now().toString()
        );

        String eventJson = objectMapper.writeValueAsString(orderEvent);

        // Produce to Kafka with authenticated identity in headers
        producer.sendAuthenticated("orders-topic", userId, eventJson);

        return ResponseEntity.accepted()
                .body(Map.of("orderId", orderId, "status", "ACCEPTED"));
    }

    public record OrderRequest(String item, int quantity) {}
}
```

---

### 4. Consumer-Side Identity Verification

The consumer reads the identity headers and can enforce additional checks.

**PaymentEventConsumer.java:**

```java
package com.example.payments.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;

@Component
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    /**
     * Process order events with identity verification.
     *
     * WHY verify identity on the consumer side:
     * - Defense in depth: Even though the gateway validated the JWT, the consumer
     *   verifies the identity header to catch internal misconfigurations or
     *   rogue producers that bypass the gateway.
     * - Audit trail: The consumer logs who initiated each event for compliance.
     */
    @KafkaListener(
            topics = "orders-topic",
            groupId = "payment-service-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderEvent(ConsumerRecord<String, String> record) {

        // Extract identity from headers
        String authenticatedUser = extractHeader(record, "X-Authenticated-User")
                .orElse("UNKNOWN");
        String roles = extractHeader(record, "X-User-Roles")
                .orElse("");
        String sourceService = extractHeader(record, "X-Source-Service")
                .orElse("UNKNOWN");

        // ---- Identity Verification ----

        // Check 1: Reject messages without identity
        if ("UNKNOWN".equals(authenticatedUser)) {
            log.error("SECURITY: Received message on '{}' partition {} offset {} " +
                            "WITHOUT authenticated user header. Discarding.",
                    record.topic(), record.partition(), record.offset());
            // Send to dead-letter topic for investigation
            return;
        }

        // Check 2: Verify the source service is trusted
        if (!isTrustedSource(sourceService)) {
            log.error("SECURITY: Untrusted source service '{}' for message on '{}' " +
                            "partition {} offset {}",
                    sourceService, record.topic(), record.partition(), record.offset());
            return;
        }

        // Check 3: Verify the user has required role
        if (!hasRequiredRole(roles, "ROLE_ORDER_WRITE")) {
            log.error("SECURITY: User '{}' missing ROLE_ORDER_WRITE for message on '{}' " +
                            "partition {} offset {}",
                    authenticatedUser, record.topic(), record.partition(), record.offset());
            return;
        }

        // ---- Process the event ----
        log.info("Processing order event from user '{}' (source: {}): {}",
                authenticatedUser, sourceService, record.value());

        // ... payment processing logic ...
    }

    private Optional<String> extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null) {
            return Optional.empty();
        }
        return Optional.of(new String(header.value(), StandardCharsets.UTF_8));
    }

    private boolean isTrustedSource(String sourceService) {
        return Arrays.asList("order-service", "checkout-service", "admin-service")
                .contains(sourceService);
    }

    private boolean hasRequiredRole(String roles, String requiredRole) {
        return roles.contains(requiredRole);
    }
}
```

---

## Production Scenario

### E-Commerce Order Pipeline

**Company**: Large e-commerce platform handling 50,000 orders/hour.

**Architecture:**

```
                                              ┌─────────────────┐
  Mobile App ──┐                              │  orders-topic   │
               │   ┌──────────┐  ┌─────────┐ │  (partitions=12)│  ┌──────────────┐
  Web App ─────┼──>│  API GW  │─>│ Order   │─>│                 │─>│  Payment Svc │
               │   │  (JWT)   │  │ Service │  │                 │  └──────────────┘
  Partner API ─┘   └──────────┘  └─────────┘  │                 │  ┌──────────────┐
                        │                      │                 │─>│ Inventory Svc│
                   Validates JWT               │                 │  └──────────────┘
                   using JWKS                  │                 │  ┌──────────────┐
                   endpoint                    │                 │─>│  Audit Svc   │
                                              └─────────────────┘  └──────────────┘
```

**Challenge:** Partners have API access but should only be allowed to create orders, not cancel them. Mobile and web users have full access.

**Solution with JWT:**
- Partner tokens are issued with `roles: ["ORDER_CREATE"]` only.
- Mobile/web tokens include `roles: ["ORDER_CREATE", "ORDER_CANCEL", "ORDER_VIEW"]`.
- The gateway checks `hasRole("ORDER_CREATE")` on `POST /api/orders`.
- The gateway checks `hasRole("ORDER_CANCEL")` on `DELETE /api/orders/{id}`.
- The identity and roles flow through to Kafka headers, so downstream services enforce the same rules.

**Metrics they track:**
- JWT validation failure rate (alert if > 1% of requests)
- Token expiration distribution (too many near-expiry tokens = clients not refreshing)
- Messages rejected by consumers due to missing identity headers (should be 0)

---

## Configuration Reference

**application.yml — Auth Server:**

```yaml
jwt:
  private-key-path: /etc/secrets/jwt/private-pkcs8.pem
  public-key-path: /etc/secrets/jwt/public.pem
  expiration-ms: 3600000    # 1 hour
  issuer: kafka-auth-server
```

**application.yml — API Gateway:**

```yaml
jwt:
  public-key-path: /etc/secrets/jwt/public.pem
  issuer: kafka-auth-server
  # JWKS endpoint (alternative to file-based public key):
  # jwks-uri: https://auth.example.com/.well-known/jwks.json
```

**application.yml — Kafka Producer:**

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      acks: all
      retries: 3
      properties:
        enable.idempotence: true
```

---

## Common Mistakes

### Mistake 1: Storing the Full JWT in Kafka Headers

```java
// WRONG: JWT in Kafka headers
record.headers().add(new RecordHeader("Authorization", jwtToken.getBytes()));
```

**Why it's wrong:**
- JWTs are 1-2 KB each. At 50,000 messages/hour, that's 50-100 MB/hour of wasted space.
- The JWT will be expired by the time a consumer reads it (especially with compacted topics).
- If the JWT is ever compromised, all historical messages contain it.

**Correct approach:** Extract the claims (userId, roles) and add them as individual headers.

### Mistake 2: Not Validating the Audience Claim

```java
// WRONG: No audience check
Jwts.parser().verifyWith(publicKey).build().parseSignedClaims(token);

// RIGHT: Require specific audience
Jwts.parser()
    .verifyWith(publicKey)
    .requireAudience("order-service")
    .build()
    .parseSignedClaims(token);
```

**Why:** Without audience validation, a token meant for `analytics-service` could be used to access `order-service`.

### Mistake 3: Symmetric Keys in a Multi-Service Architecture

```java
// WRONG: Shared secret across services
String secret = "my-super-secret-key-shared-everywhere";
```

**Why:** Every service that can verify the token can also forge tokens. One compromised service means all services are compromised.

### Mistake 4: No Clock Skew Tolerance

```java
// WRONG: Exact time matching
// RIGHT: Allow for clock differences between servers
Jwts.parser()
    .verifyWith(publicKey)
    .clockSkewSeconds(30)  // tolerate 30 seconds of clock drift
    .build()
    .parseSignedClaims(token);
```

### Mistake 5: Blocking on JWT Validation in the Kafka Consumer

```java
// WRONG: Full JWT validation on every consumed message
Claims claims = jwtTokenProvider.validateToken(headerToken);  // expensive + expired

// RIGHT: Trust the gateway's validation; verify simple headers
String userId = extractHeader(record, "X-Authenticated-User");
```

---

## Performance Considerations

| Aspect | Impact | Mitigation |
|--------|--------|------------|
| RSA signature verification | ~0.3ms per request (RSA-2048) | Cache the parsed public key; use ECDSA for lower latency (~0.1ms) |
| JWKS endpoint fetching | Network round-trip to auth server | Cache JWKS response with TTL (5-10 min); use `JwkSetCache` |
| Header overhead per message | ~200 bytes for identity headers | Negligible at typical message sizes (1-10 KB) |
| SecurityContext propagation | Thread-local storage in Spring | Use `DelegatingSecurityContextExecutor` for async producers |
| Token refresh storms | All clients refresh simultaneously | Add jitter to token expiration; use sliding window refresh |

**Benchmark Results (Spring Boot 3.x, RSA-2048):**

```
JWT Validation Throughput:
  RSA-256:   ~3,200 validations/sec/core
  ECDSA-256: ~8,500 validations/sec/core

Kafka Message Overhead (identity headers):
  Without headers: 847 bytes average message
  With headers:    1,053 bytes average message (+24%)

End-to-end latency (gateway → Kafka → consumer):
  Without JWT:  12ms p99
  With JWT:     14ms p99  (+2ms from validation)
```

---

## Edge Cases

1. **Token expires between gateway validation and Kafka produce**: Not a problem — the gateway validated at request time. The producer sends extracted claims, not the raw JWT. Consumers should not re-validate the JWT.

2. **SecurityContext lost in async producer**: Spring's `SecurityContextHolder` uses `ThreadLocal`. If you use `@Async` or `CompletableFuture`, propagate manually:
   ```java
   SecurityContext context = SecurityContextHolder.getContext();
   CompletableFuture.runAsync(() -> {
       SecurityContextHolder.setContext(context);
       producer.sendAuthenticated("topic", key, value);
   });
   ```

3. **Consumer replay**: When replaying old messages (e.g., after a bug fix), the identity headers contain the original user. Ensure audit logs distinguish between "original event" and "replayed event."

4. **Multi-tenant isolation**: If your Kafka cluster serves multiple tenants, include a `X-Tenant-ID` header and validate that the authenticated user belongs to the claimed tenant.

5. **Key rotation**: When rotating RSA keys, the auth server must publish both old and new public keys in the JWKS endpoint. Tokens signed with the old key remain valid until they expire.

---

## Best Practices

1. **Use asymmetric keys (RSA or ECDSA)** — Only the auth server holds the private key. All other services verify with the public key.

2. **Keep JWTs short-lived (15-60 min)** — Reduces the window of compromise if a token is leaked.

3. **Include minimal claims** — Only `sub`, `roles`, `iss`, `aud`, `exp`, `jti`. Do not put sensitive data (email, address) in JWTs.

4. **Propagate extracted claims, not raw JWTs** — Into Kafka headers. Smaller, no expiration issues, no token leakage risk.

5. **Validate audience** — Every service should reject tokens not intended for it.

6. **Implement token revocation** — Use the `jti` claim with a distributed blacklist (Redis) for compromised tokens.

7. **Log all authentication failures** — At the gateway and at the consumer level. Alert on anomalies.

8. **Use HTTPS everywhere** — JWTs in transit without TLS are effectively plaintext credentials.

9. **Rotate keys periodically** — Automate key rotation with overlap periods.

10. **Test with expired/tampered tokens** — Include these scenarios in integration tests.

---

## Comparison

### JWT vs API Keys vs OAuth2 Opaque Tokens

| Feature | JWT | API Key | Opaque Token |
|---------|-----|---------|--------------|
| Stateless validation | Yes (signature check) | No (requires DB lookup) | No (requires introspection endpoint) |
| Contains user info | Yes (claims in payload) | No (just an identifier) | No (server stores the info) |
| Revocation | Difficult (need blacklist) | Easy (delete from DB) | Easy (delete from server) |
| Size | 800-2000 bytes | 32-64 bytes | 32-64 bytes |
| Performance at scale | Excellent (no network call) | Poor (DB call per request) | Poor (network call per request) |
| Best for | Microservices, Kafka pipelines | Simple internal services | High-security, session-like |
| Kafka header suitability | Extract claims → headers | Store key → header | Store token ID → header |

**Recommendation for Kafka-backed microservices:** JWT for gateway authentication, extract claims into Kafka headers, use API keys only for simple internal tooling.

---

## Interview Questions

### Q1: Why shouldn't you put the raw JWT token into Kafka message headers?

**Answer:** Three reasons:
1. **Size**: JWTs are 1-2 KB. Multiplied across millions of messages, this significantly inflates storage and network costs.
2. **Expiration**: By the time a consumer processes the message (which could be minutes, hours, or days later during replay), the JWT will be expired. Re-validation would always fail.
3. **Security**: Storing raw tokens in Kafka means they're persisted on disk in the broker's log segments, potentially for weeks. If the broker is compromised, all those tokens are exposed.

The correct approach is to validate the JWT at the gateway, extract the relevant claims (user ID, roles), and add them as lightweight Kafka headers.

---

### Q2: How do you handle JWT key rotation in a microservices architecture with Kafka?

**Answer:** Use a JWKS (JSON Web Key Set) endpoint:
1. The auth server publishes its public keys at `/.well-known/jwks.json`.
2. Each key has a unique `kid` (Key ID) in the header.
3. When the auth server rotates keys, it adds the new public key to the JWKS endpoint while keeping the old one.
4. Gateways and services cache the JWKS and refresh it periodically (every 5-10 minutes) or when they encounter a `kid` they don't recognize.
5. Old keys are removed from the JWKS only after all tokens signed with them have expired (based on the longest token TTL).

For Kafka consumers processing historical messages, key rotation doesn't matter because they validate extracted claims from headers, not raw JWTs.

---

### Q3: In a Kafka pipeline, where should JWT validation happen — at the producer or the consumer?

**Answer:** JWT validation should happen at the **API gateway/producer boundary** — the point where external requests enter the system. Reasons:
- **Fail fast**: Reject unauthorized requests before they consume resources or produce invalid events.
- **Single responsibility**: The gateway is the authentication boundary. Downstream services trust the gateway's validation.
- **Performance**: Validating a JWT once at the gateway is cheaper than validating it at every consumer across every topic.
- **Token lifetime**: The JWT may be expired by the time the consumer processes the message.

The consumer should verify **extracted identity headers** (userId, roles, source service) as a defense-in-depth measure, but should not re-validate the JWT itself.

---

### Q4: How do you ensure that a rogue internal service cannot spoof Kafka headers?

**Answer:** Multiple layers:
1. **Network segmentation**: Only authenticated services can connect to the Kafka cluster (via SASL/mTLS — covered in the next document).
2. **ACLs**: Kafka ACLs restrict which service accounts can produce to which topics. A rogue service without the `order-service` credential cannot write to `orders-topic`.
3. **Header validation on consumers**: Consumers validate that the `X-Source-Service` header matches the expected producer for that topic.
4. **Mutual TLS between services**: Services authenticate to each other and to Kafka using client certificates. Impersonation requires stealing a certificate.
5. **Audit logging**: All produced messages are logged with their identity headers. Anomalies (unexpected source service, missing headers) trigger alerts.

---

### Q5: What's the difference between authentication and authorization in the context of a Kafka-backed system?

**Answer:**
- **Authentication** (covered in this document): "Who are you?" — Verified by the JWT at the gateway. The authenticated identity (user ID, roles) flows into Kafka headers.
- **Authorization** (covered in the RBAC document): "What are you allowed to do?" — Enforced at two levels:
  1. **API level**: The gateway checks if the JWT's roles allow the requested HTTP action (e.g., `ORDER_WRITE` for `POST /orders`).
  2. **Kafka level**: Kafka ACLs control which service principals can produce/consume on which topics. Consumer-side code can also check the `X-User-Roles` header to enforce business-level authorization.

The key insight is that authentication happens once at the gateway, but authorization is enforced at every layer (gateway, producer, Kafka broker, consumer).

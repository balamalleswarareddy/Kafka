# Role-Based Authorization in Kafka

## Table of Contents

- [Introduction](#introduction)
- [Learning Objectives](#learning-objectives)
- [The Problem: Authenticated but Unrestricted Access](#the-problem)
- [Authorization Layers in a Kafka System](#authorization-layers)
- [Kafka ACLs (Access Control Lists)](#kafka-acls)
  - [How ACLs Work Internally](#how-acls-work-internally)
  - [ACL Commands and Examples](#acl-commands-and-examples)
  - [Spring Boot with Kafka ACLs](#spring-boot-with-kafka-acls)
- [Custom Authorizer with OPA (Open Policy Agent)](#custom-authorizer-with-opa)
  - [Architecture](#opa-architecture)
  - [Writing Rego Policies](#writing-rego-policies)
  - [Integrating OPA with Kafka](#integrating-opa-with-kafka)
- [Application-Level RBAC for Kafka Workflows](#application-level-rbac)
  - [Role Model Design](#role-model-design)
  - [Enforcing Roles at the Producer](#enforcing-roles-at-the-producer)
  - [Enforcing Roles at the Consumer](#enforcing-roles-at-the-consumer)
- [Production Scenario: Healthcare Data Platform](#production-scenario)
- [Configuration Reference](#configuration-reference)
- [Common Mistakes](#common-mistakes)
- [Performance Considerations](#performance-considerations)
- [Edge Cases](#edge-cases)
- [Best Practices](#best-practices)
- [Comparison: ACLs vs OPA vs Application RBAC](#comparison)
- [Interview Questions](#interview-questions)

---

## Introduction

Authentication answers "Who are you?" Authorization answers "What are you allowed to do?" In a Kafka-backed system, authorization operates at multiple layers:

1. **Kafka Broker ACLs**: Control which authenticated principals can produce, consume, create topics, etc.
2. **Custom Authorizers (OPA)**: Enforce complex, context-aware policies beyond simple allow/deny.
3. **Application-Level RBAC**: Business logic that uses user roles (from JWT claims or Kafka headers) to control what actions are permitted.

This document covers all three layers with production-ready Java/Spring Boot implementations.

---

## Learning Objectives

After reading this document, you will be able to:

1. Configure and manage Kafka ACLs for fine-grained access control.
2. Implement a custom Kafka authorizer using Open Policy Agent (OPA).
3. Design and enforce application-level RBAC in Kafka producers and consumers.
4. Build a layered authorization model that combines all three approaches.
5. Avoid common authorization pitfalls in distributed Kafka systems.

---

## The Problem

### Authenticated but Unrestricted Access

After implementing authentication (mTLS, SASL), every service has a verified identity. But without authorization:

```
order-service (authenticated) ──> Can read payment-events topic?         YES ← WRONG
order-service (authenticated) ──> Can delete customer-data topic?        YES ← WRONG
order-service (authenticated) ──> Can create any new topic?              YES ← WRONG
analytics-service (authenticated) ──> Can produce to orders-topic?       YES ← WRONG
```

**Real-world consequences:**
- A bug in `analytics-service` accidentally produces malformed events to `orders-topic`, causing payment failures.
- A developer uses their service credentials to read the `customer-pii-topic` containing personal data — a GDPR violation.
- An intern's test service creates 500 topics on the production cluster, fragmenting partitions and degrading performance.

**Authorization ensures:** Each service can only perform the specific operations it needs, nothing more.

---

## Authorization Layers

```
┌────────────────────────────────────────────────────────────────────┐
│                    AUTHORIZATION LAYERS                             │
│                                                                    │
│  Layer 3: Application-Level RBAC                                   │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ "User X with role ORDER_WRITE can create orders but not     │  │
│  │  cancel orders from other users"                             │  │
│  │  Enforced in: Producer/Consumer application code             │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Layer 2: Custom Authorizer (OPA)                                  │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ "order-service can only produce to orders-* topics during   │  │
│  │  business hours from the production namespace"               │  │
│  │  Enforced at: Kafka Broker (custom authorizer plugin)        │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Layer 1: Kafka ACLs                                               │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ "order-service can PRODUCE to orders-topic"                  │  │
│  │ "payment-service can CONSUME from orders-topic"              │  │
│  │  Enforced at: Kafka Broker (built-in authorizer)             │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  Layer 0: Authentication (from previous documents)                 │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ "This connection is from order-service (verified via mTLS)"  │  │
│  │  Enforced at: Kafka Broker (SSL/SASL)                        │  │
│  └──────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────┘
```

---

## Kafka ACLs

### How ACLs Work Internally

Kafka's built-in `AclAuthorizer` (in KRaft mode) or `kafka.security.authorizer.AclAuthorizer` (with ZooKeeper) evaluates every client request against a set of ACL rules.

**ACL Structure:**

```
Principal + Host + Operation + Resource + Permission
    │         │        │          │           │
    │         │        │          │           └── ALLOW or DENY
    │         │        │          └── Topic, Group, Cluster, TransactionalId
    │         │        └── Read, Write, Create, Delete, Alter, Describe, ...
    │         └── Client IP address (* for any)
    └── User:order-service (from authentication)
```

**Evaluation order:**
1. If there are DENY rules that match, the request is **denied**.
2. If there are ALLOW rules that match, the request is **allowed**.
3. If no rules match, the request is denied (default deny).

```
Request: User:order-service wants to WRITE to Topic:orders-topic from 10.0.1.5

ACL Evaluation:
  1. Check DENY rules → No DENY rules match → Continue
  2. Check ALLOW rules →
     Rule: ALLOW User:order-service to WRITE on Topic:orders-topic from * → MATCH
  3. Result: ALLOWED
```

### ACL Commands and Examples

**Enable ACL authorization on the broker (server.properties):**

```properties
# Enable the built-in ACL authorizer
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer

# Define super users (bypass all ACLs)
super.users=User:admin;User:kafka-broker

# Allow access if no ACLs are defined for a resource (DANGEROUS in production)
# Set to false for production
allow.everyone.if.no.acl.found=false
```

**Grant order-service permission to produce to orders-topic:**

```bash
kafka-acls.sh --bootstrap-server kafka-broker-1:9094 \
    --command-config admin.properties \
    --add \
    --allow-principal "User:order-service" \
    --operation Write \
    --operation Describe \
    --topic orders-topic
```

**Grant payment-service permission to consume from orders-topic:**

```bash
# Consumer needs: Read on topic + Read on consumer group
kafka-acls.sh --bootstrap-server kafka-broker-1:9094 \
    --command-config admin.properties \
    --add \
    --allow-principal "User:payment-service" \
    --operation Read \
    --operation Describe \
    --topic orders-topic

kafka-acls.sh --bootstrap-server kafka-broker-1:9094 \
    --command-config admin.properties \
    --add \
    --allow-principal "User:payment-service" \
    --operation Read \
    --group payment-service-group
```

**Grant wildcard access to all topics with a prefix:**

```bash
# order-service can produce to any topic starting with "orders-"
kafka-acls.sh --bootstrap-server kafka-broker-1:9094 \
    --command-config admin.properties \
    --add \
    --allow-principal "User:order-service" \
    --operation Write \
    --operation Describe \
    --topic orders- \
    --resource-pattern-type prefixed
```

**Deny a specific operation (overrides ALLOW):**

```bash
# Deny analytics-service from producing to any topic (read-only access)
kafka-acls.sh --bootstrap-server kafka-broker-1:9094 \
    --command-config admin.properties \
    --add \
    --deny-principal "User:analytics-service" \
    --operation Write \
    --operation Create \
    --operation Delete \
    --topic "*" \
    --resource-pattern-type literal
```

**List all ACLs:**

```bash
kafka-acls.sh --bootstrap-server kafka-broker-1:9094 \
    --command-config admin.properties \
    --list
```

**Example output:**

```
Current ACLs for resource `ResourcePattern(resourceType=TOPIC, name=orders-topic, patternType=LITERAL)`:
    (principal=User:order-service, host=*, operation=WRITE, permissionType=ALLOW)
    (principal=User:order-service, host=*, operation=DESCRIBE, permissionType=ALLOW)
    (principal=User:payment-service, host=*, operation=READ, permissionType=ALLOW)
    (principal=User:payment-service, host=*, operation=DESCRIBE, permissionType=ALLOW)

Current ACLs for resource `ResourcePattern(resourceType=GROUP, name=payment-service-group, patternType=LITERAL)`:
    (principal=User:payment-service, host=*, operation=READ, permissionType=ALLOW)
```

### Spring Boot with Kafka ACLs

ACLs are enforced at the broker level — no code changes needed in Spring Boot. However, you need to handle `TopicAuthorizationException` gracefully:

**Producer Error Handling:**

```java
package com.example.orders.kafka;

import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SecureKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(SecureKafkaProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    public SecureKafkaProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(String topic, String key, String value) {
        kafkaTemplate.send(topic, key, value).whenComplete((result, ex) -> {
            if (ex != null) {
                if (ex.getCause() instanceof TopicAuthorizationException) {
                    // ACL denied this operation
                    log.error("AUTHORIZATION DENIED: Service does not have WRITE permission " +
                            "on topic '{}'. Check Kafka ACLs for principal.", topic);
                    // Alert security team — this could be a misconfiguration or an attack
                    alertSecurityTeam(topic, ex);
                } else {
                    log.error("Failed to send message to topic '{}'", topic, ex);
                }
            } else {
                log.debug("Message sent to {}:{}:{}", topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    private void alertSecurityTeam(String topic, Throwable ex) {
        // Integration with your alerting system (PagerDuty, Slack, etc.)
        log.error("SECURITY ALERT: Authorization failure on topic '{}': {}",
                topic, ex.getMessage());
    }
}
```

**Consumer Error Handling:**

```java
package com.example.payments.config;

import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConsumerAuthConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerAuthConfig.class);

    /**
     * Custom error handler that treats authorization errors differently from
     * transient errors.
     *
     * WHY: Authorization errors won't resolve by retrying. Retrying just floods
     * the logs. Instead, we log a clear error and stop the container.
     */
    @Bean
    public CommonErrorHandler kafkaErrorHandler() {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                (record, ex) -> {
                    if (ex.getCause() instanceof TopicAuthorizationException
                            || ex.getCause() instanceof GroupAuthorizationException) {
                        log.error("FATAL: Authorization denied for topic '{}' or group. " +
                                        "This service's Kafka ACLs are misconfigured. " +
                                        "Check with the platform team.",
                                record != null ? record.topic() : "unknown", ex);
                        // Do not retry — escalate immediately
                    } else {
                        log.error("Failed to process record from topic '{}'",
                                record != null ? record.topic() : "unknown", ex);
                    }
                },
                new FixedBackOff(1000L, 3L) // 3 retries for transient errors
        );

        // Do not retry authorization errors
        handler.addNotRetryableExceptions(
                TopicAuthorizationException.class,
                GroupAuthorizationException.class
        );

        return handler;
    }
}
```

---

## Custom Authorizer with OPA

### Architecture {#opa-architecture}

Kafka ACLs are limited to simple allow/deny rules on principals, resources, and operations. For complex policies, you need a custom authorizer.

**Open Policy Agent (OPA)** is a general-purpose policy engine that uses a declarative language (Rego) to define authorization policies. It can express rules like:
- "Allow writes to `orders-topic` only from `order-service` running in the `production` namespace."
- "Deny reads on `pii-*` topics outside business hours."
- "Allow creating topics only if the name matches `{team}-{environment}-*`."

```
┌───────────────────────────────────────────────────────────────┐
│                      Kafka Broker                              │
│                                                                │
│  ┌──────────────────────────────────────────────────────────┐ │
│  │              Custom OPA Authorizer                        │ │
│  │                                                           │ │
│  │  Client Request                                           │ │
│  │  ┌────────────────────────┐                               │ │
│  │  │ Principal: order-svc   │                               │ │
│  │  │ Operation: WRITE       │──────> OPA Sidecar            │ │
│  │  │ Resource: orders-topic │        ┌──────────────────┐   │ │
│  │  │ Host: 10.0.1.5        │───────>│ Rego Policy       │   │ │
│  │  └────────────────────────┘       │                    │   │ │
│  │                                   │ allow {            │   │ │
│  │                                   │   input.principal  │   │ │
│  │                                   │   == "order-svc"   │   │ │
│  │                                   │   input.operation  │   │ │
│  │                                   │   == "Write"       │   │ │
│  │                ┌───────┐          │   startswith(      │   │ │
│  │                │ALLOWED│<─────────│   input.resource,  │   │ │
│  │                └───────┘          │   "orders-")       │   │ │
│  │                                   │ }                  │   │ │
│  │                                   └──────────────────┘   │ │
│  └──────────────────────────────────────────────────────────┘ │
└───────────────────────────────────────────────────────────────┘
```

### Writing Rego Policies

**policy.rego — Kafka Authorization Policy:**

```rego
package kafka.authz

import future.keywords.if
import future.keywords.in

default allow := false

# Super users bypass all checks
allow if {
    input.principal in super_users
}

super_users := {"admin", "kafka-broker-internal"}

# Rule 1: order-service can produce to orders-* topics
allow if {
    input.principal == "order-service"
    input.operation == "Write"
    startswith(input.resource.name, "orders-")
    input.resource.resourceType == "Topic"
}

# Rule 2: payment-service can consume from orders-topic and payment-* topics
allow if {
    input.principal == "payment-service"
    input.operation == "Read"
    input.resource.resourceType == "Topic"
    allowed_topics := {"orders-topic", "payment-events", "payment-results"}
    input.resource.name in allowed_topics
}

# Rule 3: payment-service can use its consumer group
allow if {
    input.principal == "payment-service"
    input.operation == "Read"
    input.resource.resourceType == "Group"
    input.resource.name == "payment-service-group"
}

# Rule 4: Any service can describe topics (needed for metadata)
allow if {
    input.operation == "Describe"
    input.resource.resourceType == "Topic"
}

# Rule 5: Deny all writes to PII topics except from user-service
allow if {
    input.operation == "Write"
    startswith(input.resource.name, "pii-")
    input.principal == "user-service"
}

# Rule 6: Time-based restriction — no writes during maintenance windows
deny if {
    input.operation == "Write"
    is_maintenance_window
}

is_maintenance_window if {
    # Maintenance window: Sunday 02:00-06:00 UTC
    time.weekday(time.now_ns()) == "Sunday"
    hour := time.clock(time.now_ns())[0]
    hour >= 2
    hour < 6
}

# Final decision: allow unless explicitly denied
decision := "ALLOWED" if {
    allow
    not deny
}

decision := "DENIED" if {
    not allow
}

decision := "DENIED" if {
    deny
}
```

### Integrating OPA with Kafka

**KafkaOpaAuthorizer.java — Custom Authorizer Plugin:**

```java
package com.example.kafka.authorizer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.server.authorizer.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletionStage;

/**
 * Kafka Authorizer that delegates authorization decisions to OPA.
 *
 * WHY OPA instead of built-in ACLs:
 * - ACLs can only express "principal X can do operation Y on resource Z."
 * - OPA can express arbitrary policies: time-based, context-aware, conditional.
 * - Policies are stored as code, versioned in Git, and testable.
 * - Centralized policy management across all Kafka clusters.
 *
 * DEPLOYMENT:
 * - OPA runs as a sidecar container alongside each Kafka broker.
 * - Communication is localhost HTTP, adding ~1ms per authorization check.
 * - OPA caches policies in memory for sub-millisecond evaluation.
 */
public class KafkaOpaAuthorizer implements Authorizer {

    private static final Logger log = LoggerFactory.getLogger(KafkaOpaAuthorizer.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private HttpClient httpClient;
    private String opaUrl;

    @Override
    public Map<Endpoint, ? extends CompletionStage<Void>> start(AuthorizerServerInfo serverInfo) {
        return Collections.emptyMap();
    }

    @Override
    public void configure(Map<String, ?> configs) {
        this.opaUrl = (String) configs.getOrDefault(
                "opa.authorizer.url",
                "http://localhost:8181/v1/data/kafka/authz/decision"
        );

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(500))
                .build();

        log.info("OPA Kafka Authorizer configured with URL: {}", opaUrl);
    }

    @Override
    public List<AuthorizationResult> authorize(
            AuthorizableRequestContext requestContext,
            List<Action> actions) {

        List<AuthorizationResult> results = new ArrayList<>();

        for (Action action : actions) {
            AuthorizationResult result = evaluateWithOpa(requestContext, action);
            results.add(result);

            if (result == AuthorizationResult.DENIED) {
                log.warn("OPA DENIED: principal={}, operation={}, resource={}/{}",
                        requestContext.principal().getName(),
                        action.operation(),
                        action.resourcePattern().resourceType(),
                        action.resourcePattern().name());
            }
        }

        return results;
    }

    private AuthorizationResult evaluateWithOpa(
            AuthorizableRequestContext context, Action action) {

        try {
            // Build OPA input
            Map<String, Object> input = Map.of(
                    "principal", context.principal().getName(),
                    "operation", action.operation().name(),
                    "resource", Map.of(
                            "resourceType", action.resourcePattern().resourceType().name(),
                            "name", action.resourcePattern().name()
                    ),
                    "host", context.clientAddress().getHostAddress(),
                    "listener", context.listenerName()
            );

            String requestBody = objectMapper.writeValueAsString(Map.of("input", input));

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(opaUrl))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(requestBody))
                    .timeout(Duration.ofMillis(200))
                    .build();

            HttpResponse<String> response = httpClient.send(
                    request, HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() == 200) {
                JsonNode json = objectMapper.readTree(response.body());
                String decision = json.path("result").asText("DENIED");
                return "ALLOWED".equals(decision)
                        ? AuthorizationResult.ALLOWED
                        : AuthorizationResult.DENIED;
            }

            // OPA error — fail closed (deny)
            log.error("OPA returned status {}: {}", response.statusCode(), response.body());
            return AuthorizationResult.DENIED;

        } catch (IOException | InterruptedException e) {
            // OPA unreachable — fail closed (deny)
            log.error("OPA communication failed, denying request", e);
            return AuthorizationResult.DENIED;
        }
    }

    @Override
    public List<? extends CompletionStage<AclCreateResult>> createAcls(
            AuthorizableRequestContext context, List<AclBinding> aclBindings) {
        // ACL management not supported — policies are managed in OPA
        throw new UnsupportedOperationException("Use OPA policy management");
    }

    @Override
    public List<? extends CompletionStage<AclDeleteResult>> deleteAcls(
            AuthorizableRequestContext context, List<AclBindingFilter> filters) {
        throw new UnsupportedOperationException("Use OPA policy management");
    }

    @Override
    public Iterable<AclBinding> acls(AclBindingFilter filter) {
        return Collections.emptyList();
    }

    @Override
    public void close() {
        // No cleanup needed
    }
}
```

**Kafka Broker Configuration for OPA:**

```properties
# Use the OPA authorizer
authorizer.class.name=com.example.kafka.authorizer.KafkaOpaAuthorizer

# OPA sidecar URL
opa.authorizer.url=http://localhost:8181/v1/data/kafka/authz/decision

# Super users still bypass OPA (safety net)
super.users=User:admin;User:kafka-broker-internal
```

---

## Application-Level RBAC

### Role Model Design

While Kafka ACLs control which services can access which topics, **application-level RBAC** controls what individual users can do within a service.

```
┌────────────────────────────────────────────────────────────────┐
│                    APPLICATION ROLE MODEL                       │
│                                                                │
│  Role: ORDER_ADMIN                                             │
│  ├── Can create orders                                         │
│  ├── Can cancel any order                                      │
│  ├── Can view all orders                                       │
│  └── Can modify order status                                   │
│                                                                │
│  Role: ORDER_WRITE                                             │
│  ├── Can create orders                                         │
│  ├── Can cancel OWN orders only                                │
│  └── Can view OWN orders only                                  │
│                                                                │
│  Role: ORDER_READ                                              │
│  └── Can view OWN orders only                                  │
│                                                                │
│  Role: ANALYTICS_READ                                          │
│  ├── Can view aggregated order statistics                      │
│  └── Cannot view individual order details                      │
│                                                                │
│  How roles flow:                                               │
│  JWT claims → API Gateway → Kafka headers → Consumer           │
│  { "roles": ["ORDER_WRITE"] }                                  │
│       → X-User-Roles: ROLE_ORDER_WRITE                         │
│            → Consumer checks role before processing            │
└────────────────────────────────────────────────────────────────┘
```

### Enforcing Roles at the Producer

**RoleEnforcingProducer.java:**

```java
package com.example.orders.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Produces Kafka events only if the current user has the required role.
 *
 * WHY enforce roles at the producer (not just the gateway):
 * - Defense in depth: The gateway might have a broad role check (ORDER_WRITE),
 *   but the producer enforces specific business rules.
 * - Event types matter: "create order" and "cancel order" go to the same topic
 *   but require different roles.
 * - Internal services: Some producers are triggered by internal events (CRON, Saga),
 *   not HTTP requests. The gateway doesn't see these.
 */
@Component
public class RoleEnforcingProducer {

    private static final Logger log = LoggerFactory.getLogger(RoleEnforcingProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    // Map event types to required roles
    private static final Map<String, String> EVENT_ROLE_MAPPING = Map.of(
            "ORDER_CREATED", "ROLE_ORDER_WRITE",
            "ORDER_CANCELLED", "ROLE_ORDER_WRITE",
            "ORDER_STATUS_CHANGED", "ROLE_ORDER_ADMIN",
            "ORDER_BULK_EXPORT", "ROLE_ORDER_ADMIN"
    );

    public RoleEnforcingProducer(KafkaTemplate<String, String> kafkaTemplate,
                                  ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Produce an event to Kafka only if the current user has the required role
     * for the given event type.
     */
    public void produceEvent(String topic, String key, String eventType,
                              Object eventPayload) throws Exception {

        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth == null || !auth.isAuthenticated()) {
            throw new AccessDeniedException("No authenticated user in context");
        }

        // Check if the user has the required role for this event type
        String requiredRole = EVENT_ROLE_MAPPING.get(eventType);
        if (requiredRole != null) {
            Set<String> userRoles = auth.getAuthorities().stream()
                    .map(GrantedAuthority::getAuthority)
                    .collect(Collectors.toSet());

            if (!userRoles.contains(requiredRole)) {
                log.warn("RBAC DENIED: User '{}' with roles {} attempted to produce " +
                                "event type '{}' (requires '{}')",
                        auth.getName(), userRoles, eventType, requiredRole);
                throw new AccessDeniedException(
                        "User does not have role " + requiredRole +
                        " required for event type " + eventType);
            }
        }

        // User is authorized — produce the event
        String userId = auth.getName();
        String roles = auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .collect(Collectors.joining(","));

        String valueJson = objectMapper.writeValueAsString(eventPayload);

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, valueJson);
        record.headers().add(header("X-Event-Type", eventType));
        record.headers().add(header("X-Authenticated-User", userId));
        record.headers().add(header("X-User-Roles", roles));
        record.headers().add(header("X-Auth-Timestamp", Instant.now().toString()));

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to produce {} event for user '{}'", eventType, userId, ex);
            } else {
                log.info("Produced {} event for user '{}' to {}:{}:{}",
                        eventType, userId, topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    private RecordHeader header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }
}
```

### Enforcing Roles at the Consumer

**RoleAwareOrderConsumer.java:**

```java
package com.example.fulfillment.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Consumes order events with role-based processing rules.
 *
 * WHY check roles at the consumer:
 * - The consumer may process events from multiple producers.
 * - Not all producers enforce the same role model (especially during migration).
 * - Business rules may differ by consumer: "Only ORDER_ADMIN cancellations
 *   trigger immediate refund; ORDER_WRITE cancellations go to approval queue."
 */
@Component
public class RoleAwareOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(RoleAwareOrderConsumer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "orders-topic", groupId = "fulfillment-group")
    public void handleOrderEvent(ConsumerRecord<String, String> record) {

        String eventType = extractHeader(record, "X-Event-Type");
        String userId = extractHeader(record, "X-Authenticated-User");
        String roles = extractHeader(record, "X-User-Roles");

        log.info("Received {} event from user '{}' with roles [{}]",
                eventType, userId, roles);

        Set<String> roleSet = new HashSet<>(Arrays.asList(roles.split(",")));

        switch (eventType) {
            case "ORDER_CREATED" -> handleOrderCreated(record, userId, roleSet);
            case "ORDER_CANCELLED" -> handleOrderCancelled(record, userId, roleSet);
            case "ORDER_STATUS_CHANGED" -> handleStatusChanged(record, userId, roleSet);
            default -> log.warn("Unknown event type: {}", eventType);
        }
    }

    private void handleOrderCreated(ConsumerRecord<String, String> record,
                                     String userId, Set<String> roles) {
        // Any authenticated user with ORDER_WRITE can create orders
        if (!roles.contains("ROLE_ORDER_WRITE") && !roles.contains("ROLE_ORDER_ADMIN")) {
            log.error("CONSUMER RBAC: User '{}' created order without ORDER_WRITE role. " +
                    "Sending to audit topic.", userId);
            // Send to audit/security topic for investigation
            return;
        }

        log.info("Processing order creation by user '{}'", userId);
        // ... fulfillment logic ...
    }

    private void handleOrderCancelled(ConsumerRecord<String, String> record,
                                       String userId, Set<String> roles) {
        try {
            JsonNode orderData = objectMapper.readTree(record.value());
            String orderOwner = orderData.path("userId").asText();

            if (roles.contains("ROLE_ORDER_ADMIN")) {
                // Admins can cancel any order — immediate refund
                log.info("Admin '{}' cancelled order. Processing immediate refund.", userId);
                processImmediateRefund(orderData);
            } else if (roles.contains("ROLE_ORDER_WRITE") && userId.equals(orderOwner)) {
                // Users can cancel their own orders — goes to approval
                log.info("User '{}' cancelled own order. Sending to approval queue.", userId);
                sendToApprovalQueue(orderData);
            } else {
                // Unauthorized cancellation attempt
                log.error("CONSUMER RBAC: User '{}' attempted to cancel order owned by '{}' " +
                        "without ADMIN role", userId, orderOwner);
            }
        } catch (Exception e) {
            log.error("Failed to process cancellation event", e);
        }
    }

    private void handleStatusChanged(ConsumerRecord<String, String> record,
                                      String userId, Set<String> roles) {
        if (!roles.contains("ROLE_ORDER_ADMIN")) {
            log.error("CONSUMER RBAC: Non-admin user '{}' changed order status. " +
                    "This should only come from admin operations.", userId);
            return;
        }

        log.info("Admin '{}' changed order status. Updating fulfillment.", userId);
        // ... status update logic ...
    }

    private String extractHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header != null
                ? new String(header.value(), StandardCharsets.UTF_8)
                : "UNKNOWN";
    }

    private void processImmediateRefund(JsonNode orderData) {
        // ... refund processing ...
    }

    private void sendToApprovalQueue(JsonNode orderData) {
        // ... approval queue logic ...
    }
}
```

---

## Production Scenario

### Healthcare Data Platform

**Company:** Hospital network with Kafka-backed patient data pipeline.

**Regulatory requirement (HIPAA):** Access to patient data must be role-based and fully auditable.

```
┌──────────────────────────────────────────────────────────────────┐
│                 HEALTHCARE AUTHORIZATION MODEL                    │
│                                                                  │
│  Kafka Topic: patient-records                                    │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────────┐│
│  │ Kafka ACL Layer                                              ││
│  │  ALLOW ehr-service WRITE patient-records                     ││
│  │  ALLOW lab-service WRITE patient-records                     ││
│  │  ALLOW physician-portal CONSUME patient-records              ││
│  │  DENY  billing-service READ patient-records  ← no PII       ││
│  └─────────────────────────────────────────────────────────────┘│
│                                                                  │
│  ┌─────────────────────────────────────────────────────────────┐│
│  │ OPA Policy Layer                                             ││
│  │  patient-records writes only from services in "clinical"     ││
│  │  namespace                                                   ││
│  │  patient-records reads only during hospital operating hours  ││
│  │  (emergency override flag available)                         ││
│  └─────────────────────────────────────────────────────────────┘│
│                                                                  │
│  ┌─────────────────────────────────────────────────────────────┐│
│  │ Application RBAC Layer                                       ││
│  │  PHYSICIAN role: Can view patient records in their department││
│  │  NURSE role: Can view vital signs only                       ││
│  │  ADMIN role: Can view all records (audit logged)             ││
│  │  RESEARCHER role: Can view de-identified records only        ││
│  └─────────────────────────────────────────────────────────────┘│
│                                                                  │
│  Result: Three layers of defense for HIPAA compliance            │
└──────────────────────────────────────────────────────────────────┘
```

---

## Configuration Reference

**Complete Kafka Broker ACL Configuration:**

```properties
# Enable authorization
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer

# Super users (bypass ACLs)
super.users=User:admin;User:kafka-broker-0;User:kafka-broker-1;User:kafka-broker-2

# Default: deny if no ACLs match (production setting)
allow.everyone.if.no.acl.found=false

# Log authorization decisions (useful for debugging, disable in high-throughput production)
kafka.authorizer.logger=INFO
```

**admin.properties (for ACL management commands):**

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
    username="admin" \
    password="${ADMIN_PASSWORD}";
ssl.truststore.location=/etc/kafka/certs/truststore.jks
ssl.truststore.password=${TRUSTSTORE_PASSWORD}
```

---

## Common Mistakes

### Mistake 1: Forgetting Consumer Group ACLs

```bash
# WRONG: Only granting Read on the topic
kafka-acls.sh --add --allow-principal "User:payment-service" \
    --operation Read --topic orders-topic

# Consumer fails with: GroupAuthorizationException

# RIGHT: Grant Read on both the topic AND the consumer group
kafka-acls.sh --add --allow-principal "User:payment-service" \
    --operation Read --topic orders-topic
kafka-acls.sh --add --allow-principal "User:payment-service" \
    --operation Read --group payment-service-group
```

### Mistake 2: Using allow.everyone.if.no.acl.found=true in Production

```properties
# WRONG: Falls through to "allow" if no ACL exists
allow.everyone.if.no.acl.found=true

# This means ANY new topic or resource without explicit ACLs is open to everyone
# RIGHT:
allow.everyone.if.no.acl.found=false
```

### Mistake 3: Over-Privileged Service Accounts

```bash
# WRONG: Giving a service full cluster admin access
kafka-acls.sh --add --allow-principal "User:order-service" \
    --operation All --cluster

# RIGHT: Minimum required permissions
kafka-acls.sh --add --allow-principal "User:order-service" \
    --operation Write --operation Describe --topic orders-topic
```

### Mistake 4: Not Testing ACLs Before Deployment

```bash
# TEST your ACLs: Try to produce from an unauthorized service
kafka-console-producer.sh \
    --bootstrap-server kafka-broker:9094 \
    --topic orders-topic \
    --producer.config unauthorized-service.properties

# Expected: TopicAuthorizationException
# If it succeeds, your ACLs are misconfigured
```

### Mistake 5: Relying Solely on Application-Level RBAC

```
# WRONG approach:
"We'll check roles in the consumer code, no need for Kafka ACLs"

# Problem: A rogue service can bypass your code entirely and consume directly
# from the broker using kafka-console-consumer

# RIGHT approach: Use ALL THREE layers
# Layer 1: Kafka ACLs (broker enforced, cannot be bypassed)
# Layer 2: OPA policies (context-aware rules)
# Layer 3: Application RBAC (business logic)
```

---

## Performance Considerations

| Aspect | Kafka ACLs | OPA Authorizer | Application RBAC |
|--------|-----------|----------------|-------------------|
| Evaluation time | < 0.01ms (in-memory hash lookup) | 0.1-1ms (HTTP call to OPA sidecar) | ~0 (in-process code) |
| Scalability | Excellent | Good (OPA scales horizontally) | Excellent |
| Memory overhead | ~1KB per ACL rule | OPA sidecar: 50-200MB | Negligible |
| Startup impact | ACLs loaded at broker start | OPA must be available before broker | None |
| Hot reload | Yes (ACLs can be added without restart) | Yes (OPA policies reload without restart) | Requires app restart |

**Optimization for OPA:**
- Run OPA as a sidecar (localhost), not as a remote service.
- Use OPA's decision logging to identify slow policies.
- Bundle policies instead of loading them from files (faster evaluation).
- Set aggressive HTTP timeouts (200ms) with fail-closed behavior.

---

## Edge Cases

1. **ACL for a topic that doesn't exist yet:** Kafka ACLs can be created before the topic exists. This is useful for pre-provisioning access. When the topic is later created, the ACL is immediately active.

2. **Wildcard principal with DENY:** `DENY User:* WRITE topic:*` denies all users, including super users if `super.users` is not configured. Always configure `super.users` before adding DENY rules.

3. **Consumer group prefix ACLs:** If multiple instances of a service use dynamic consumer group names (e.g., `payment-service-{instance-id}`), use prefixed ACLs:
   ```bash
   kafka-acls.sh --add --allow-principal "User:payment-service" \
       --operation Read --group payment-service- --resource-pattern-type prefixed
   ```

4. **Transactional producers:** Transactional producers require additional ACLs:
   ```bash
   kafka-acls.sh --add --allow-principal "User:order-service" \
       --operation Write --operation Describe --transactional-id order-service-tx-
       --resource-pattern-type prefixed
   ```

5. **OPA sidecar crash:** If OPA crashes, all authorization checks fail closed (denied). This blocks all Kafka operations. Run OPA with a process supervisor and health checks. Consider a fallback to cached decisions for brief outages.

---

## Best Practices

1. **Default deny** — Set `allow.everyone.if.no.acl.found=false`. Every service must explicitly be granted access.

2. **Least privilege** — Grant the minimum operations needed. A consumer doesn't need `Write`. A producer doesn't need `Read`.

3. **Use prefixed ACLs** — Instead of one ACL per topic, use `--resource-pattern-type prefixed` to cover `orders-*` topics.

4. **Automate ACL provisioning** — Use Terraform, Ansible, or a Git-based workflow. No manual `kafka-acls.sh` commands in production.

5. **Audit all access** — Enable Kafka's authorizer logging. Feed authorization events to a SIEM system.

6. **Separate admin credentials** — ACL management commands require a super user. Store admin credentials in a vault, not in developer laptops.

7. **Test ACLs in CI/CD** — Write integration tests that verify a service can access its allowed topics and is denied on others.

8. **Layer your authorization** — Kafka ACLs for service-level access, OPA for context-aware policies, application RBAC for user-level access.

9. **Review ACLs regularly** — Remove stale ACLs for decommissioned services. Conduct quarterly access reviews.

10. **Document the role model** — Maintain a clear document mapping services to topics to roles. This is the security blueprint.

---

## Comparison

### Kafka ACLs vs OPA vs Application RBAC

| Feature | Kafka ACLs | OPA Custom Authorizer | Application RBAC |
|---------|-----------|----------------------|-------------------|
| Enforcement point | Kafka broker | Kafka broker (plugin) | Application code |
| Bypass risk | Very low (broker-enforced) | Very low (broker-enforced) | Higher (code can be buggy) |
| Policy complexity | Simple (principal/operation/resource) | Arbitrary (Rego language) | Arbitrary (Java code) |
| Granularity | Per-topic, per-group | Per-topic, per-message (with context) | Per-event, per-field |
| Management | CLI/API | Git-based policy repo | Application config |
| Audit | Broker logs | OPA decision logs | Application logs |
| Setup effort | Low | High | Medium |
| Maintenance | Low | Medium | Ongoing (as business rules change) |
| When to use | Always (baseline) | Complex policies, multi-tenant | Business-level user permissions |

**Recommendation:** Use Kafka ACLs as the baseline (always). Add OPA when you need context-aware policies. Add application RBAC when you need per-user business-level access control.

---

## Interview Questions

### Q1: What's the difference between Kafka ACLs and application-level RBAC? When would you use each?

**Answer:**
- **Kafka ACLs** control which authenticated **services** (principals) can perform **broker operations** (produce, consume, create topic) on **Kafka resources** (topics, consumer groups). They are enforced at the broker level and cannot be bypassed by application code.
- **Application-level RBAC** controls what **individual users** can do within the business domain (create order, cancel order, view order). It is enforced in application code based on user roles from JWT claims or Kafka headers.

**When to use ACLs:** Always — they are the first line of defense. Every Kafka topic should have explicit ACLs.
**When to use application RBAC:** When different users within the same service have different permissions (e.g., regular users can create orders, only admins can cancel others' orders).

**Example:** `order-service` has ACL permission to produce to `orders-topic` (broker-level). Within `order-service`, a user with role `ORDER_WRITE` can create an order, but only a user with `ORDER_ADMIN` can bulk-export orders. Both actions produce to the same topic, but the application checks the user's role before producing.

---

### Q2: How would you implement a "break glass" emergency access mechanism in Kafka?

**Answer:** For emergencies where standard access controls must be overridden (e.g., an incident requiring access to a restricted topic):

1. **Pre-provision a "break glass" user** in Kafka with broad ACLs, stored in a secure vault with dual-approval access.
2. **The user's credentials require two-person authorization** to retrieve (e.g., both an on-call engineer and a security team member must approve).
3. **All operations under the break-glass credential are logged** to a tamper-proof audit trail (write-ahead log, immutable Kafka topic).
4. **Time-limited:** The break-glass session is automatically revoked after 1 hour or when the incident is resolved.
5. **Post-incident review:** Every use of break-glass access triggers a mandatory security review.

In OPA, this can be modeled as:

```rego
allow if {
    input.principal == "break-glass-user"
    input.metadata.incident_id != ""
    input.metadata.approved_by_count >= 2
}
```

---

### Q3: Your Kafka consumer is getting TopicAuthorizationException after a cluster migration. What are your troubleshooting steps?

**Answer:**
1. **Verify the principal name:** The service's authenticated identity may have changed during migration (different certificate CN or SASL username). Check `kafka-acls.sh --list` on the new cluster.
2. **Check if ACLs were migrated:** ACLs stored in ZooKeeper are not automatically migrated to a KRaft cluster. Re-create them using `kafka-acls.sh` or Terraform.
3. **Check the consumer group name:** If the consumer group name changed, the consumer needs a new ACL for the new group name.
4. **Check the listener name:** If the broker uses per-listener authorization and the consumer connects to a different listener, the ACLs may not apply.
5. **Check super.users:** Ensure the admin credentials used for ACL management are in the `super.users` list on the new cluster.
6. **Check broker logs:** Look for `[kafka.authorizer.logger]` entries showing the denied request's principal, operation, and resource.
7. **Test with kafka-console-consumer:** Use the same credentials to rule out application-level issues.

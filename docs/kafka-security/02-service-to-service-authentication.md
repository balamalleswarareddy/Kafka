# Service-to-Service Authentication in Kafka

## Table of Contents

- [Introduction](#introduction)
- [Learning Objectives](#learning-objectives)
- [The Problem: Trusting Internal Services](#the-problem)
- [Authentication Mechanisms Overview](#authentication-mechanisms-overview)
- [Architecture Overview](#architecture-overview)
- [Mechanism 1: Mutual TLS (mTLS)](#mechanism-1-mutual-tls-mtls)
  - [How mTLS Works](#how-mtls-works)
  - [Step-by-Step: Setting Up mTLS for Kafka](#step-by-step-setting-up-mtls-for-kafka)
  - [Spring Boot Kafka mTLS Configuration](#spring-boot-kafka-mtls-configuration)
  - [Certificate Management in Production](#certificate-management-in-production)
- [Mechanism 2: SASL Authentication](#mechanism-2-sasl-authentication)
  - [SASL/PLAIN](#saslplain)
  - [SASL/SCRAM](#saslscram)
  - [SASL/OAUTHBEARER](#sasloauthbearer)
  - [Spring Boot SASL Configuration](#spring-boot-sasl-configuration)
- [Mechanism 3: OAuth2 for Kafka](#mechanism-3-oauth2-for-kafka)
  - [OAuth2 Flow for Kafka Clients](#oauth2-flow-for-kafka-clients)
  - [Implementation with Spring Boot](#implementation-with-spring-boot)
- [Production Scenario: Multi-Team Platform](#production-scenario)
- [Common Mistakes](#common-mistakes)
- [Performance Considerations](#performance-considerations)
- [Edge Cases](#edge-cases)
- [Best Practices](#best-practices)
- [Comparison: mTLS vs SASL vs OAuth2](#comparison)
- [Interview Questions](#interview-questions)

---

## Introduction

In the previous document, we covered how to authenticate external users at the API gateway using JWT. But what about the services themselves? When `order-service` connects to Kafka to produce messages, how does the Kafka broker know it's really `order-service` and not a compromised container or a rogue process?

**Service-to-service authentication** ensures that every service connecting to Kafka is verified — that its identity is cryptographically proven before it can produce or consume messages. This is the foundation upon which all other security controls (ACLs, quotas, audit logging) are built.

---

## Learning Objectives

After reading this document, you will be able to:

1. Explain why internal services must authenticate to Kafka, even within a private network.
2. Configure Mutual TLS (mTLS) between Spring Boot services and Kafka brokers.
3. Set up SASL authentication (PLAIN, SCRAM, OAUTHBEARER) for Kafka clients.
4. Implement OAuth2-based Kafka authentication for dynamic, token-based credentials.
5. Choose the right authentication mechanism for your architecture.

---

## The Problem

### Why Authenticate Internal Services?

Consider a Kafka cluster on an internal network:

```
  ┌───────────────── Internal Network ─────────────────┐
  │                                                     │
  │  order-service ──produce──> orders-topic            │
  │  payment-service ──consume──> orders-topic          │
  │  analytics-service ──consume──> orders-topic        │
  │                                                     │
  │  ??? ──produce──> orders-topic   ← Who is this?     │
  └─────────────────────────────────────────────────────┘
```

**Without service authentication:**
- Any process on the network can connect to Kafka.
- A compromised container can read messages from any topic (including PII, payment data).
- A developer's local machine on the VPN can produce test data to production topics.
- There is no audit trail of which service performed which operation.
- Kafka ACLs are useless because there's no authenticated identity to apply them to.

**Real incident (anonymized):** A QA engineer connected their local Kafka consumer to the production cluster to debug an issue. Their consumer joined the production consumer group, stole partitions, and caused processing delays for 47 minutes. With SASL authentication, this would have been rejected immediately because the QA engineer's credentials were not authorized for the production cluster.

---

## Authentication Mechanisms Overview

```
┌─────────────────────────────────────────────────────────────────┐
│              Kafka Authentication Mechanisms                     │
├──────────────┬───────────────┬───────────────┬─────────────────┤
│   mTLS       │  SASL/PLAIN   │  SASL/SCRAM   │ SASL/OAUTHBEARER│
│              │               │               │                 │
│ Certificate- │  Username/    │  Challenge-   │  OAuth2 token-  │
│ based mutual │  Password     │  response     │  based          │
│ auth at TLS  │  (simple)     │  (salted hash)│  (dynamic)      │
│ handshake    │               │               │                 │
├──────────────┼───────────────┼───────────────┼─────────────────┤
│ Best for:    │ Best for:     │ Best for:     │ Best for:       │
│ High-sec     │ Dev/testing   │ Production    │ Cloud/dynamic   │
│ environments │ environments  │ environments  │ environments    │
└──────────────┴───────────────┴───────────────┴─────────────────┘
```

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        PRODUCTION ENVIRONMENT                           │
│                                                                         │
│  ┌──────────────────┐              ┌──────────────────────────────────┐ │
│  │  Certificate      │              │        Kafka Cluster             │ │
│  │  Authority (CA)   │              │                                  │ │
│  │                   │   Issues     │  ┌────────┐ ┌────────┐          │ │
│  │  - Root CA        │──────────────│──│Broker 1│ │Broker 2│ ...      │ │
│  │  - Intermediate CA│   certs      │  │(mTLS)  │ │(mTLS)  │          │ │
│  │                   │              │  │(SASL)  │ │(SASL)  │          │ │
│  └──────────────────┘              │  └────┬───┘ └────┬───┘          │ │
│           │                         │       │          │               │ │
│           │ Issues certs            │       │          │               │ │
│           ▼                         │       │          │               │ │
│  ┌──────────────────┐              │       │          │               │ │
│  │  order-service    │──────────────│───────┘          │               │ │
│  │  CN=order-svc     │   mTLS +     │                  │               │ │
│  │  cert + key       │   produce    │                  │               │ │
│  └──────────────────┘              │                  │               │ │
│  ┌──────────────────┐              │                  │               │ │
│  │  payment-service  │──────────────│──────────────────┘               │ │
│  │  CN=payment-svc   │   mTLS +     │                                  │ │
│  │  cert + key       │   consume    │                                  │ │
│  └──────────────────┘              └──────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Mechanism 1: Mutual TLS (mTLS)

### How mTLS Works

Standard TLS (one-way) only verifies the server's identity — the client checks the server's certificate. **Mutual TLS** adds a second step: the server also verifies the client's certificate.

```
Standard TLS:
  Client ──────────> Server
         "Show me your cert"
  Client <────────── Server
         Server cert ✅
  Client ──────────> Server
         Encrypted data

Mutual TLS:
  Client ──────────> Server
         "Show me your cert"
  Client <────────── Server
         Server cert ✅
  Client ──────────> Server
         "Here's MY cert"  ← Additional step
  Client <────────── Server
         Client cert ✅     ← Server verifies client
  Client ──────────> Server
         Encrypted data
```

**For Kafka:** The broker's certificate proves it's a legitimate broker. The client's certificate proves it's a legitimate service (e.g., `order-service`). The Common Name (CN) or Subject Alternative Name (SAN) in the client certificate becomes the Kafka principal used for ACLs.

### Step-by-Step: Setting Up mTLS for Kafka

**Step 1: Create a Certificate Authority (CA)**

```bash
# Create the CA's private key
openssl genrsa -out ca-key.pem 4096

# Create the CA's self-signed certificate (valid for 10 years)
openssl req -new -x509 -key ca-key.pem -out ca-cert.pem -days 3650 \
    -subj "/C=US/ST=CA/O=MyOrg/CN=Kafka-CA"
```

**Step 2: Generate Broker Certificates**

```bash
# Generate broker's private key and CSR
openssl req -newkey rsa:2048 -nodes \
    -keyout broker1-key.pem -out broker1-csr.pem \
    -subj "/C=US/ST=CA/O=MyOrg/CN=kafka-broker-1.internal"

# Sign with the CA (include SAN for hostname verification)
openssl x509 -req -in broker1-csr.pem \
    -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
    -out broker1-cert.pem -days 365 \
    -extfile <(printf "subjectAltName=DNS:kafka-broker-1.internal,DNS:localhost")

# Create Java KeyStore (JKS) for the broker
openssl pkcs12 -export -in broker1-cert.pem -inkey broker1-key.pem \
    -out broker1.p12 -name broker1 -password pass:changeit

keytool -importkeystore -srckeystore broker1.p12 -srcstoretype PKCS12 \
    -destkeystore broker1-keystore.jks -deststorepass changeit \
    -srcstorepass changeit

# Create TrustStore with the CA certificate
keytool -import -file ca-cert.pem -alias ca \
    -keystore kafka-truststore.jks -storepass changeit -noprompt
```

**Step 3: Generate Client (Service) Certificates**

```bash
# Generate order-service certificate
openssl req -newkey rsa:2048 -nodes \
    -keyout order-svc-key.pem -out order-svc-csr.pem \
    -subj "/C=US/ST=CA/O=MyOrg/CN=order-service"

openssl x509 -req -in order-svc-csr.pem \
    -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
    -out order-svc-cert.pem -days 365

# Create PKCS12 keystore
openssl pkcs12 -export -in order-svc-cert.pem -inkey order-svc-key.pem \
    -out order-svc.p12 -name order-service -password pass:changeit

keytool -importkeystore -srckeystore order-svc.p12 -srcstoretype PKCS12 \
    -destkeystore order-svc-keystore.jks -deststorepass changeit \
    -srcstorepass changeit
```

**Step 4: Configure Kafka Broker (server.properties)**

```properties
# Enable mTLS on a dedicated listener
listeners=PLAINTEXT://0.0.0.0:9092,SSL://0.0.0.0:9093
advertised.listeners=PLAINTEXT://kafka-broker-1:9092,SSL://kafka-broker-1:9093

# SSL configuration
ssl.keystore.location=/etc/kafka/certs/broker1-keystore.jks
ssl.keystore.password=changeit
ssl.key.password=changeit

# TrustStore — contains the CA cert to verify client certificates
ssl.truststore.location=/etc/kafka/certs/kafka-truststore.jks
ssl.truststore.password=changeit

# REQUIRE client authentication (mutual TLS)
ssl.client.auth=required

# Use the CN from the client certificate as the Kafka principal
ssl.principal.mapping.rules=RULE:^CN=([a-zA-Z0-9._-]+),.*$/$1/,DEFAULT

# Inter-broker communication also uses SSL
security.inter.broker.protocol=SSL
```

### Spring Boot Kafka mTLS Configuration

**application.yml:**

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-broker-1:9093,kafka-broker-2:9093
    security:
      protocol: SSL
    ssl:
      key-store-location: classpath:certs/order-svc-keystore.jks
      key-store-password: ${KAFKA_KEYSTORE_PASSWORD}
      key-store-type: JKS
      trust-store-location: classpath:certs/kafka-truststore.jks
      trust-store-password: ${KAFKA_TRUSTSTORE_PASSWORD}
      trust-store-type: JKS
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
    consumer:
      group-id: order-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
```

**Programmatic Configuration (for fine-grained control):**

```java
package com.example.orders.config;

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
public class KafkaMtlsConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.ssl.key-store-location}")
    private String keyStoreLocation;

    @Value("${spring.kafka.ssl.key-store-password}")
    private String keyStorePassword;

    @Value("${spring.kafka.ssl.trust-store-location}")
    private String trustStoreLocation;

    @Value("${spring.kafka.ssl.trust-store-password}")
    private String trustStorePassword;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        // Basic producer config
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // SSL/mTLS config
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");

        // Client's keystore — contains the service's private key and certificate
        // The broker uses this to verify the client's identity
        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keyStoreLocation);
        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, keyStorePassword);
        props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, keyStorePassword);
        props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, "JKS");

        // TrustStore — contains the CA cert to verify the broker's certificate
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStoreLocation);
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, trustStorePassword);
        props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "JKS");

        // Verify that the broker's hostname matches its certificate
        props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "https");

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

### Certificate Management in Production

**Automated rotation with HashiCorp Vault:**

```java
package com.example.common.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.vault.core.VaultPkiOperations;
import org.springframework.vault.support.CertificateBundle;

import java.io.FileOutputStream;
import java.security.KeyStore;

/**
 * Automatically rotates Kafka client certificates using HashiCorp Vault's PKI engine.
 *
 * WHY automate rotation:
 * - Manual rotation is error-prone and often forgotten.
 * - Short-lived certificates (30 days) limit the blast radius of a compromise.
 * - Vault issues certificates on-demand, no need to pre-generate and distribute.
 *
 * HOW it works:
 * 1. Every 24 hours, this component requests a new certificate from Vault.
 * 2. The new certificate is written to the JKS keystore file.
 * 3. The Kafka client picks up the new certificate on the next connection.
 */
@Component
public class CertificateRotator {

    private static final Logger log = LoggerFactory.getLogger(CertificateRotator.class);

    private final VaultPkiOperations pkiOperations;

    public CertificateRotator(VaultPkiOperations pkiOperations) {
        this.pkiOperations = pkiOperations;
    }

    @Scheduled(fixedRate = 86400000) // Every 24 hours
    public void rotateCertificate() {
        try {
            log.info("Requesting new Kafka client certificate from Vault");

            CertificateBundle cert = pkiOperations.issueCertificate(
                    "kafka-pki",              // Vault PKI mount
                    "kafka-client-role",      // Vault PKI role
                    // Vault will generate a cert with CN=order-service, valid for 30 days
                    org.springframework.vault.support.VaultCertificateRequest.builder()
                            .commonName("order-service")
                            .ttl(java.time.Duration.ofDays(30))
                            .build()
            ).getData();

            // Write to JKS keystore
            KeyStore keyStore = cert.createKeyStore("order-service");
            try (FileOutputStream fos = new FileOutputStream("/etc/kafka/certs/order-svc-keystore.jks")) {
                keyStore.store(fos, "changeit".toCharArray());
            }

            log.info("Certificate rotated successfully. New cert expires: {}",
                    cert.getX509Certificate().getNotAfter());

        } catch (Exception e) {
            log.error("Certificate rotation failed", e);
            // Alert on-call — certificate rotation failure is P1
        }
    }
}
```

---

## Mechanism 2: SASL Authentication

SASL (Simple Authentication and Security Layer) is a framework for authentication. Kafka supports several SASL mechanisms.

### SASL/PLAIN

The simplest mechanism — username and password sent in plaintext over the connection. **Must always be used with TLS encryption** to prevent credential sniffing.

**Kafka Broker Configuration (server.properties):**

```properties
# Enable SASL_SSL listener (SASL + TLS encryption)
listeners=SASL_SSL://0.0.0.0:9094
advertised.listeners=SASL_SSL://kafka-broker-1:9094

# SASL mechanism
sasl.enabled.mechanisms=PLAIN
sasl.mechanism.inter.broker.protocol=PLAIN
security.inter.broker.protocol=SASL_SSL

# SSL for encryption
ssl.keystore.location=/etc/kafka/certs/broker1-keystore.jks
ssl.keystore.password=changeit
ssl.truststore.location=/etc/kafka/certs/kafka-truststore.jks
ssl.truststore.password=changeit
```

**Broker JAAS Configuration (kafka_server_jaas.conf):**

```
KafkaServer {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="admin"
    password="admin-secret"
    user_admin="admin-secret"
    user_order-service="order-svc-password-123"
    user_payment-service="payment-svc-password-456"
    user_analytics-service="analytics-svc-password-789";
};
```

### SASL/SCRAM

SCRAM (Salted Challenge Response Authentication Mechanism) is more secure than PLAIN — the password is never sent over the wire. Instead, a challenge-response protocol proves the client knows the password without revealing it.

**Create SCRAM credentials:**

```bash
# Create a user with SCRAM-SHA-256
kafka-configs.sh --bootstrap-server kafka-broker-1:9092 \
    --alter --add-config 'SCRAM-SHA-256=[password=order-svc-password-123]' \
    --entity-type users --entity-name order-service

# Verify
kafka-configs.sh --bootstrap-server kafka-broker-1:9092 \
    --describe --entity-type users --entity-name order-service
```

**Broker Configuration (server.properties):**

```properties
listeners=SASL_SSL://0.0.0.0:9094
sasl.enabled.mechanisms=SCRAM-SHA-256
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256
security.inter.broker.protocol=SASL_SSL
```

### SASL/OAUTHBEARER

Uses OAuth2 tokens for authentication — clients obtain a token from an OAuth2 server (like Keycloak) and present it to the Kafka broker.

**Broker Configuration (server.properties):**

```properties
listeners=SASL_SSL://0.0.0.0:9094
sasl.enabled.mechanisms=OAUTHBEARER
sasl.mechanism.inter.broker.protocol=OAUTHBEARER

# Configure the broker to validate tokens
listener.name.sasl_ssl.oauthbearer.sasl.server.callback.handler.class=\
    org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler

listener.name.sasl_ssl.oauthbearer.sasl.jaas.config=\
    org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
    clientId="kafka-broker" \
    clientSecret="broker-secret" \
    scope="kafka" \
    tokenEndpointUrl="https://keycloak.internal/realms/kafka/protocol/openid-connect/token";
```

### Spring Boot SASL Configuration

**application.yml (SASL/SCRAM):**

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-broker-1:9094
    security:
      protocol: SASL_SSL
    properties:
      sasl.mechanism: SCRAM-SHA-256
      sasl.jaas.config: >
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="${KAFKA_SASL_USERNAME}"
        password="${KAFKA_SASL_PASSWORD}";
    ssl:
      trust-store-location: classpath:certs/kafka-truststore.jks
      trust-store-password: ${KAFKA_TRUSTSTORE_PASSWORD}
```

**Programmatic SASL Configuration:**

```java
package com.example.orders.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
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
public class KafkaSaslConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.sasl.username}")
    private String saslUsername;

    @Value("${kafka.sasl.password}")
    private String saslPassword;

    @Value("${spring.kafka.ssl.trust-store-location}")
    private String trustStoreLocation;

    @Value("${spring.kafka.ssl.trust-store-password}")
    private String trustStorePassword;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // SASL_SSL = SASL authentication + TLS encryption
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");

        // SCRAM-SHA-256 mechanism
        props.put(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-256");

        // JAAS config — credentials for this service
        // WHY inline JAAS: Avoids managing separate jaas.conf files in containers
        String jaasConfig = String.format(
                "org.apache.kafka.common.security.scram.ScramLoginModule required " +
                "username=\"%s\" password=\"%s\";",
                saslUsername, saslPassword);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, jaasConfig);

        // TrustStore to verify broker certificates
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStoreLocation);
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, trustStorePassword);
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

## Mechanism 3: OAuth2 for Kafka

### OAuth2 Flow for Kafka Clients

```
┌────────────────┐          ┌─────────────────┐          ┌──────────────┐
│  order-service │          │  OAuth2 Server   │          │ Kafka Broker │
│  (Kafka Client)│          │  (Keycloak)      │          │              │
└───────┬────────┘          └────────┬─────────┘          └──────┬───────┘
        │                            │                           │
        │ 1. Client Credentials Grant│                           │
        │  POST /token               │                           │
        │  client_id=order-service   │                           │
        │  client_secret=xxx         │                           │
        │  grant_type=client_creds   │                           │
        │───────────────────────────>│                           │
        │                            │                           │
        │ 2. Access Token Response   │                           │
        │  { "access_token": "eyJ.." │                           │
        │    "expires_in": 300 }     │                           │
        │<───────────────────────────│                           │
        │                            │                           │
        │ 3. Connect with OAuth token│                           │
        │  SASL/OAUTHBEARER          │                           │
        │  token: eyJ...             │                           │
        │───────────────────────────────────────────────────────>│
        │                            │                           │
        │                            │ 4. Validate token         │
        │                            │<──────────────────────────│
        │                            │ (introspect or JWKS)      │
        │                            │──────────────────────────>│
        │                            │                           │
        │ 5. Authenticated           │                           │
        │  Principal: order-service  │                           │
        │<───────────────────────────────────────────────────────│
        │                            │                           │
```

### Implementation with Spring Boot

**Custom OAuthBearer Callback Handler:**

```java
package com.example.orders.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.internals.secured.BasicOAuthBearerToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.*;

/**
 * Custom callback handler that obtains OAuth2 tokens from an authorization server
 * and provides them to the Kafka SASL/OAUTHBEARER mechanism.
 *
 * WHY a custom handler:
 * - Full control over token acquisition, caching, and error handling.
 * - Can implement retry logic and circuit breaker for the token endpoint.
 * - Allows custom claim extraction for Kafka principal mapping.
 */
public class KafkaOAuthCallbackHandler implements org.apache.kafka.common.security.auth.AuthenticateCallbackHandler {

    private static final Logger log = LoggerFactory.getLogger(KafkaOAuthCallbackHandler.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final HttpClient httpClient = HttpClient.newHttpClient();

    private String tokenEndpoint;
    private String clientId;
    private String clientSecret;
    private String scope;

    // Token cache to avoid requesting a new token for every connection
    private volatile OAuthBearerToken cachedToken;

    @Override
    public void configure(Map<String, ?> configs, String saslMechanism,
                          List<AppConfigurationEntry> jaasConfigEntries) {
        // Extract OAuth config from JAAS config
        Map<String, String> options = (Map<String, String>) jaasConfigEntries.get(0).getOptions();
        this.tokenEndpoint = options.get("tokenEndpointUrl");
        this.clientId = options.get("clientId");
        this.clientSecret = options.get("clientSecret");
        this.scope = options.getOrDefault("scope", "kafka");
    }

    @Override
    public void handle(Callback[] callbacks) throws IOException, UnsupportedCallbackException {
        for (Callback callback : callbacks) {
            if (callback instanceof org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback tokenCallback) {
                tokenCallback.token(getOrRefreshToken());
            } else {
                throw new UnsupportedCallbackException(callback);
            }
        }
    }

    /**
     * Get a cached token or request a new one if expired/missing.
     *
     * WHY cache tokens:
     * - Kafka clients reconnect frequently (on errors, rebalances, metadata refreshes).
     * - Each reconnection triggers SASL authentication.
     * - Without caching, each reconnection would hit the OAuth2 server.
     * - With caching, we only request a new token when the current one expires.
     */
    private OAuthBearerToken getOrRefreshToken() throws IOException {
        if (cachedToken != null && cachedToken.lifetimeMs() > System.currentTimeMillis() + 30000) {
            // Token still valid for at least 30 more seconds
            return cachedToken;
        }

        log.info("Requesting new OAuth2 token from {}", tokenEndpoint);

        String requestBody = String.format(
                "grant_type=client_credentials&client_id=%s&client_secret=%s&scope=%s",
                clientId, clientSecret, scope);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(tokenEndpoint))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(requestBody))
                .build();

        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() != 200) {
                throw new IOException("Token request failed with status " + response.statusCode()
                        + ": " + response.body());
            }

            JsonNode json = objectMapper.readTree(response.body());
            String accessToken = json.get("access_token").asText();
            long expiresIn = json.get("expires_in").asLong();

            long lifetimeMs = System.currentTimeMillis() + (expiresIn * 1000);

            cachedToken = new BasicOAuthBearerToken(
                    accessToken,
                    Set.of(scope),
                    lifetimeMs,
                    clientId,         // principal name
                    Instant.now().toEpochMilli()
            );

            log.info("Obtained OAuth2 token for '{}', expires in {} seconds", clientId, expiresIn);
            return cachedToken;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Token request interrupted", e);
        }
    }

    @Override
    public void close() {
        // No cleanup needed
    }
}
```

**Spring Boot Configuration for OAuth:**

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-broker-1:9094
    security:
      protocol: SASL_SSL
    properties:
      sasl.mechanism: OAUTHBEARER
      sasl.login.callback.handler.class: com.example.orders.config.KafkaOAuthCallbackHandler
      sasl.jaas.config: >
        org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required
        clientId="${KAFKA_OAUTH_CLIENT_ID}"
        clientSecret="${KAFKA_OAUTH_CLIENT_SECRET}"
        scope="kafka"
        tokenEndpointUrl="${OAUTH_TOKEN_ENDPOINT}";
    ssl:
      trust-store-location: classpath:certs/kafka-truststore.jks
      trust-store-password: ${KAFKA_TRUSTSTORE_PASSWORD}
```

---

## Production Scenario

### Multi-Team Platform

**Company:** A fintech platform with 15 engineering teams, each owning different microservices.

**Challenge:** Every team needs Kafka access, but:
- The payments team must not read HR data topics.
- QA environments must not connect to production brokers.
- When a team is offboarded (acqui-hire, reorg), their access must be revoked immediately.

**Solution: SASL/SCRAM with centralized credential management:**

```
┌─────────────────────────────────────────────────────────┐
│                   Credential Flow                        │
│                                                          │
│  Team A requests access    HashiCorp Vault               │
│  ──────────────────────>  ┌──────────────────┐           │
│                           │ Vault KV Store   │           │
│                           │                  │           │
│                           │ order-svc:       │           │
│                           │   user: order-a  │           │
│                           │   pass: [random] │           │
│                           │   topics: orders │           │
│                           │   env: prod      │ ──sync──> │  Kafka Broker
│                           │                  │           │  (SCRAM Users)
│                           │ payment-svc:     │           │
│                           │   user: pay-b    │           │
│                           │   pass: [random] │           │
│                           │   topics: payments│          │
│                           │   env: prod      │           │
│                           └──────────────────┘           │
│                                                          │
│  Offboarding:                                            │
│  1. Revoke Vault access                                  │
│  2. Delete SCRAM user from Kafka                         │
│  3. Remove ACLs                                          │
│  = Instant access revocation                             │
└─────────────────────────────────────────────────────────┘
```

**Results:**
- 0 unauthorized access incidents in 2 years.
- Average time to provision new service access: 15 minutes (automated pipeline).
- Average time to revoke access: < 1 minute (Vault + Kafka ACL deletion).

---

## Common Mistakes

### Mistake 1: SASL/PLAIN Without TLS

```properties
# WRONG: SASL_PLAINTEXT sends credentials in clear text over the network
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN

# RIGHT: Always use SASL_SSL
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
```

**Why:** Anyone sniffing the network (tcpdump, Wireshark) sees the username and password.

### Mistake 2: Self-Signed Certificates Without a CA

```bash
# WRONG: Each service has its own self-signed cert
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem

# RIGHT: All certs signed by the same CA
openssl x509 -req -in service.csr -CA ca-cert.pem -CAkey ca-key.pem ...
```

**Why:** Without a shared CA, every service's truststore must include every other service's certificate. Adding a new service requires updating every existing service. With a CA, you add the CA cert once and all future certificates are automatically trusted.

### Mistake 3: Hardcoded Credentials in application.yml

```yaml
# WRONG
spring:
  kafka:
    properties:
      sasl.jaas.config: >
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="order-service"
        password="super-secret-password-in-git";

# RIGHT: Use environment variables
spring:
  kafka:
    properties:
      sasl.jaas.config: >
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="${KAFKA_SASL_USERNAME}"
        password="${KAFKA_SASL_PASSWORD}";
```

### Mistake 4: Not Enabling Hostname Verification

```java
// WRONG: Disabling hostname verification
props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");

// RIGHT: Always verify hostnames match certificate SAN
props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "https");
```

**Why:** Without hostname verification, an attacker can present any valid certificate signed by the same CA. With verification, the certificate must match the broker's hostname.

### Mistake 5: Same Credentials for All Environments

```
# WRONG: Same user/password for dev, staging, production
order-service / prod-password-123 → dev cluster
order-service / prod-password-123 → staging cluster
order-service / prod-password-123 → production cluster

# RIGHT: Environment-specific credentials
order-service-dev / [random] → dev cluster
order-service-staging / [random] → staging cluster
order-service-prod / [random] → production cluster
```

---

## Performance Considerations

| Aspect | mTLS | SASL/SCRAM | SASL/OAUTHBEARER |
|--------|------|------------|-------------------|
| Connection setup time | ~5ms (TLS handshake + cert exchange) | ~3ms (SASL + TLS) | ~50-200ms (token fetch + SASL + TLS) |
| Steady-state overhead | Negligible (TLS encryption only) | Negligible | Negligible after auth |
| Reconnection cost | ~5ms (cached session) | ~3ms | ~50-200ms if token expired |
| CPU overhead | Higher (cert validation) | Lower (hash comparison) | Medium (token validation) |
| Scalability | Excellent | Excellent | Depends on OAuth2 server |

**Key insight:** The performance overhead of any authentication mechanism is paid only during connection establishment, not on every message. Kafka clients maintain long-lived connections, so the amortized cost is near zero.

**Optimization tips:**
1. **Use connection pooling** — Spring Kafka does this by default.
2. **Cache OAuth2 tokens** — Don't request a new token for every reconnection.
3. **Use ECDSA instead of RSA for mTLS** — Smaller certificates, faster handshakes.
4. **Enable TLS session resumption** — Speeds up reconnections after brief disconnections.

---

## Edge Cases

1. **Certificate expiration during active connection:** Kafka doesn't check certificate expiration on active connections — only during the TLS handshake. An expired certificate won't cause immediate disconnection, but any reconnection will fail. Monitor certificate expiry and rotate before expiration.

2. **Clock skew and SCRAM nonces:** SCRAM uses timestamp-based nonces. If the client and broker clocks are more than 5 minutes apart, authentication may fail. Use NTP on all servers.

3. **OAuth2 server down during Kafka reconnection:** If the OAuth2 server is unreachable, the client cannot obtain a new token and will fail to reconnect. Mitigation: Cache tokens aggressively and use a circuit breaker for the token endpoint.

4. **Broker restart with mTLS:** After a broker restart, all clients reconnect simultaneously, causing a spike in TLS handshakes. A cluster of 10,000 clients reconnecting simultaneously can overwhelm the broker's CPU. Mitigation: Stagger client reconnection with `reconnect.backoff.ms` and `reconnect.backoff.max.ms`.

5. **Mixed authentication listeners:** Kafka supports multiple listeners with different authentication mechanisms. For example, `SASL_SSL://0.0.0.0:9094` for external services and `SSL://0.0.0.0:9093` (mTLS) for internal services. Ensure clients connect to the correct listener.

---

## Best Practices

1. **Always encrypt the transport layer** — Use `SSL` or `SASL_SSL`. Never `PLAINTEXT` or `SASL_PLAINTEXT` in production.

2. **Use short-lived credentials** — Certificates valid for 30-90 days (with automated rotation). OAuth2 tokens valid for 5-15 minutes.

3. **Unique credentials per service** — Never share credentials between services. This enables fine-grained ACLs and audit logging.

4. **Automate credential management** — Use HashiCorp Vault, AWS Secrets Manager, or Kubernetes Secrets. Manual credential distribution doesn't scale.

5. **Enable hostname verification** — Always set `ssl.endpoint.identification.algorithm=https`.

6. **Monitor authentication failures** — Alert on repeated auth failures from a single IP or service — it may indicate a credential compromise or misconfiguration.

7. **Separate listeners for internal vs external access** — Use mTLS for internal services and SASL/OAUTHBEARER for external partners.

8. **Test authentication in CI/CD** — Use Testcontainers to run a Kafka broker with authentication enabled in integration tests.

9. **Document the authentication setup** — Which mechanism, where credentials are stored, how to rotate, who to contact.

10. **Plan for credential revocation** — Have a runbook for immediately revoking a service's access (delete SCRAM user, revoke certificate, remove OAuth client).

---

## Comparison

### mTLS vs SASL/SCRAM vs SASL/OAUTHBEARER

| Feature | mTLS | SASL/SCRAM | SASL/OAUTHBEARER |
|---------|------|------------|-------------------|
| Authentication type | Certificate-based | Password-based (salted) | Token-based |
| Credential format | X.509 certificate + private key | Username + password | OAuth2 access token |
| Credential storage | File system (keystore) | Kafka ZooKeeper / KRaft | OAuth2 server |
| Rotation | Replace certificate | Update password | Automatic (short-lived tokens) |
| Revocation | CRL or OCSP | Delete user | Revoke token / client |
| Setup complexity | High (CA, certs, keystores) | Medium (SCRAM users, JAAS) | High (OAuth2 server + callback handlers) |
| Operational overhead | Medium (cert management) | Low (password rotation) | Low (automated by OAuth2) |
| Inter-broker auth | Yes (standard) | Yes | Yes (but complex) |
| Best for | High-security, regulated | General production | Cloud-native, dynamic environments |
| Audit granularity | Per-certificate CN/SAN | Per-username | Per-OAuth2 client |
| Kubernetes integration | Good (cert-manager) | Good (Secrets) | Excellent (service accounts) |

**Decision Matrix:**

```
Is your environment Kubernetes-native with an OAuth2 server?
  └─ Yes → SASL/OAUTHBEARER
  └─ No
      Are you in a regulated industry (finance, healthcare)?
        └─ Yes → mTLS
        └─ No
            Do you need simple, centralized credential management?
              └─ Yes → SASL/SCRAM
              └─ No → Start with SASL/SCRAM, migrate to mTLS later
```

---

## Interview Questions

### Q1: What's the difference between SSL and SASL_SSL in Kafka's security.protocol?

**Answer:**
- **SSL**: Uses TLS encryption for data in transit. If `ssl.client.auth=required`, also does mTLS for client authentication. The client's identity is derived from the certificate's CN/SAN.
- **SASL_SSL**: Uses TLS for encryption AND SASL for authentication. The client authenticates via a SASL mechanism (PLAIN, SCRAM, OAUTHBEARER) rather than a client certificate. The client's identity is the SASL username.

The key difference is **how the client proves its identity**: SSL uses a certificate, SASL_SSL uses a username/password or token.

You can also combine them: use SSL (mTLS) for inter-broker communication and SASL_SSL for client-to-broker communication.

---

### Q2: How would you implement zero-downtime credential rotation for Kafka SASL/SCRAM?

**Answer:** Step-by-step:

1. **Create a new SCRAM user** with the new password alongside the existing user:
   ```bash
   kafka-configs.sh --alter --add-config 'SCRAM-SHA-256=[password=new-pass]' \
       --entity-type users --entity-name order-service-v2
   ```

2. **Update the service's configuration** to use the new credentials (via environment variable or Vault).

3. **Rolling restart** the service instances. As each instance restarts, it picks up the new credentials.

4. **Verify all instances are using the new credentials** (check Kafka broker logs for successful authentication with the new username).

5. **Delete the old SCRAM user**:
   ```bash
   kafka-configs.sh --alter --delete-config 'SCRAM-SHA-256' \
       --entity-type users --entity-name order-service-v1
   ```

During this process, there's a window where both old and new credentials are valid, ensuring zero downtime.

---

### Q3: Why is mTLS preferred over SASL/PLAIN for inter-broker communication?

**Answer:**
- **SASL/PLAIN** requires a shared username/password between brokers. If one broker is compromised, the attacker has credentials that work on all brokers.
- **mTLS** gives each broker a unique certificate. Compromising one broker's certificate only affects that broker. The certificate can be revoked without affecting other brokers.
- **mTLS** provides both authentication and encryption in a single mechanism, whereas SASL/PLAIN requires a separate TLS layer.
- **mTLS** integrates with enterprise PKI infrastructure (Active Directory, Vault, cert-manager), making it easier to manage in large organizations.

---

### Q4: A service cannot connect to Kafka after a certificate rotation. How do you troubleshoot?

**Answer:** Systematic checklist:

1. **Check certificate validity**: `openssl x509 -in cert.pem -noout -dates` — Is the new certificate within its validity period?
2. **Check CA chain**: `openssl verify -CAfile ca-cert.pem cert.pem` — Is the new certificate signed by the expected CA?
3. **Check keystore**: `keytool -list -v -keystore keystore.jks` — Is the new certificate in the keystore? Is there a private key entry?
4. **Check truststore**: Is the CA that signed the new certificate in the broker's truststore?
5. **Check hostname match**: Does the certificate's CN/SAN match the hostname the broker expects?
6. **Check Kafka broker logs**: Look for `SSL handshake failed` or `Failed authentication` entries.
7. **Check client logs**: Look for `SSL peer shut down incorrectly` or `certificate_unknown`.
8. **Test with openssl**: `openssl s_client -connect kafka-broker:9093 -cert cert.pem -key key.pem -CAfile ca-cert.pem`
9. **Check file permissions**: Can the service process read the keystore file?
10. **Check password**: Is the keystore password correct in the environment variable?

---

### Q5: How would you design a Kafka authentication architecture for a multi-cloud deployment?

**Answer:**
For multi-cloud (e.g., AWS + GCP), I would use **SASL/OAUTHBEARER** with a centralized OAuth2 server:

1. **Central OAuth2 server** (e.g., Keycloak or Auth0) accessible from both clouds.
2. **Each service** in each cloud uses the **Client Credentials Grant** to obtain tokens specific to its Kafka cluster.
3. **Kafka brokers** in each cloud validate tokens against the central OAuth2 server (via JWKS endpoint).
4. **Benefits**:
   - No certificates to distribute across clouds (no mTLS cross-cloud complexity).
   - Centralized access control — disable a service in one place, it loses access everywhere.
   - Short-lived tokens reduce the blast radius of compromise.
5. **Fallback**: Use **SASL/SCRAM** with credentials synced via a secrets manager (e.g., Vault with cross-cloud replication) for environments where the OAuth2 server is unavailable.

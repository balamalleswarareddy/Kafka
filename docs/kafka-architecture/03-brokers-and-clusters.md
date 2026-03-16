# Kafka Brokers and Clusters - Complete Deep Dive

## Table of Contents
1. [Introduction](#introduction)
2. [What is a Kafka Broker?](#what-is-a-kafka-broker)
3. [Broker Internal Architecture](#broker-internal-architecture)
4. [Cluster Formation and Management](#cluster-formation-and-management)
5. [ZooKeeper Mode vs KRaft Mode](#zookeeper-mode-vs-kraft-mode)
6. [Controller Broker](#controller-broker)
7. [Broker Discovery and Bootstrap](#broker-discovery-and-bootstrap)
8. [Storage Architecture](#storage-architecture)
9. [Network Architecture](#network-architecture)
10. [Production Configuration](#production-configuration)
11. [Spring Boot Connection Configuration](#spring-boot-connection-configuration)
12. [Common Mistakes](#common-mistakes)
13. [Performance Considerations](#performance-considerations)
14. [Interview Questions](#interview-questions)

---

## Introduction

A Kafka **broker** is a single Kafka server instance that receives messages from producers, stores them on disk, and serves them to consumers. A **cluster** is a group of brokers working together to provide scalability, fault tolerance, and high availability.

### Learning Objectives
- Understand broker internals and responsibilities
- Learn how clusters are formed and managed
- Compare ZooKeeper vs KRaft for metadata management
- Master broker configuration for production
- Understand network threading model

---

## What is a Kafka Broker?

### Core Responsibilities

A Kafka broker is responsible for:

```
┌──────────────────────────────────────────────────────┐
│                   KAFKA BROKER                        │
│                                                       │
│  1. Receive messages from producers                   │
│  2. Persist messages to disk (log segments)           │
│  3. Serve messages to consumers                       │
│  4. Replicate data to/from other brokers              │
│  5. Handle client requests (metadata, offsets, etc.)  │
│  6. Participate in leader election                    │
│  7. Manage log retention and compaction               │
└──────────────────────────────────────────────────────┘
```

### Broker Identity

Every broker in a cluster has a unique identity:

```java
// server.properties
broker.id=0          // Unique integer ID
listeners=PLAINTEXT://kafka-broker-0:9092
```

Each broker:
- Has a unique `broker.id` (integer)
- Listens on a configured network address
- Maintains its own set of log directories
- Independently handles requests for its partitions

### Broker as a Partition Leader or Follower

```
                    Cluster with 3 Brokers
┌─────────────────────────────────────────────────────┐
│                                                      │
│  Broker 0              Broker 1           Broker 2   │
│  ┌──────────┐         ┌──────────┐      ┌──────────┐│
│  │ Topic-A  │         │ Topic-A  │      │ Topic-A  ││
│  │ P0(L)    │         │ P0(F)    │      │ P1(L)    ││
│  │ P1(F)    │         │ P2(L)    │      │ P1(F)    ││
│  │ P2(F)    │         │ P2(F)    │      │ P0(F)    ││
│  └──────────┘         └──────────┘      └──────────┘│
│                                                      │
│  (L) = Leader    (F) = Follower                      │
└─────────────────────────────────────────────────────┘
```

- **Leader**: Handles all read/write requests for a partition
- **Follower**: Replicates data from the leader, ready for failover

---

## Broker Internal Architecture

### Thread Model

Kafka uses a multi-threaded architecture for handling network requests:

```
                    Broker Thread Architecture
┌──────────────────────────────────────────────────────┐
│                                                       │
│  Acceptor Thread (1)                                  │
│  └── Accepts new TCP connections                      │
│                                                       │
│  Network Threads (num.network.threads = 3)            │
│  ├── Thread-0: Read requests from socket              │
│  ├── Thread-1: Read requests from socket              │
│  └── Thread-2: Read requests from socket              │
│       │                                               │
│       ▼                                               │
│  Request Queue (queued.max.requests = 500)            │
│       │                                               │
│       ▼                                               │
│  I/O Threads (num.io.threads = 8)                     │
│  ├── Thread-0: Process request (produce/fetch)        │
│  ├── Thread-1: Process request                        │
│  ├── ...                                              │
│  └── Thread-7: Process request                        │
│       │                                               │
│       ▼                                               │
│  Response Queue                                       │
│       │                                               │
│       ▼                                               │
│  Network Threads send responses back to clients       │
│                                                       │
└──────────────────────────────────────────────────────┘
```

### Request Processing Pipeline

```java
// Simplified view of how a broker processes a Produce request

// Step 1: Network thread reads the request
Request request = socketChannel.read();

// Step 2: Request is placed in the request queue
requestQueue.put(request);

// Step 3: I/O thread picks up the request
if (request.apiKey == ApiKeys.PRODUCE) {
    // Step 4: Validate the request
    validateProduceRequest(request);

    // Step 5: Append to the local log
    LogAppendResult result = log.appendAsLeader(records);

    // Step 6: If acks=all, wait for followers to replicate
    if (requiredAcks == -1) {
        delayedProducePurgatory.tryCompleteElseWatch(result);
    }

    // Step 7: Send response back to producer
    sendResponse(new ProduceResponse(result));
}
```

### Purgatory: Delayed Operations

Kafka uses a "purgatory" mechanism for operations that can't be completed immediately:

```
┌─────────────────────────────────────────────┐
│              PURGATORY                        │
│                                               │
│  DelayedProduce:                              │
│  - Waiting for acks=all replication           │
│  - Timeout: request.timeout.ms                │
│                                               │
│  DelayedFetch:                                │
│  - Consumer waiting for new data              │
│  - Timeout: fetch.max.wait.ms                 │
│                                               │
│  DelayedJoin:                                 │
│  - Consumer group rebalance waiting           │
│  - Timeout: session.timeout.ms                │
│                                               │
│  Timer Wheel:                                 │
│  - Efficiently manages timeout expiration     │
│  - Hierarchical timing wheel                  │
│  - O(1) insertion and deletion                │
└─────────────────────────────────────────────┘
```

---

## Cluster Formation and Management

### How Brokers Form a Cluster

```
              Cluster Formation Process
                                                 
  Step 1: Broker starts and reads configuration
  ┌─────────────┐
  │  Broker 0   │─── Reads server.properties
  │  Starting   │    (broker.id, zookeeper/kraft config)
  └──────┬──────┘
         │
  Step 2: Registers with metadata service
         │
         ▼
  ┌─────────────────┐
  │  ZooKeeper or   │◄── Broker registers:
  │  KRaft Quorum   │    /brokers/ids/0
  └────────┬────────┘    {host, port, endpoints}
           │
  Step 3: Other brokers discover each other
           │
           ▼
  ┌─────────────────────────────────────┐
  │    Cluster is formed                 │
  │                                      │
  │  Broker 0 ←──→ Broker 1 ←──→ Broker 2│
  │                                      │
  │  Controller elected                  │
  │  Partitions assigned                 │
  │  Replication started                 │
  └─────────────────────────────────────┘
```

### Cluster Metadata

Every broker maintains a cache of cluster metadata:

```
Cluster Metadata Cache (every broker):
┌─────────────────────────────────────────┐
│ Topic: orders                            │
│   Partition 0: Leader=Broker0, ISR=[0,1] │
│   Partition 1: Leader=Broker1, ISR=[1,2] │
│   Partition 2: Leader=Broker2, ISR=[2,0] │
│                                          │
│ Topic: payments                          │
│   Partition 0: Leader=Broker1, ISR=[1,0] │
│   ...                                    │
│                                          │
│ Brokers: [0, 1, 2]                       │
│ Controller: Broker 0                     │
└─────────────────────────────────────────┘
```

---

## ZooKeeper Mode vs KRaft Mode

### ZooKeeper Mode (Legacy)

```
┌──────────────────────────────────────────────────────────┐
│                 ZooKeeper Mode                            │
│                                                           │
│  ┌───────────┐  ┌───────────┐  ┌───────────┐            │
│  │ ZK Node 1 │──│ ZK Node 2 │──│ ZK Node 3 │            │
│  └─────┬─────┘  └─────┬─────┘  └─────┬─────┘            │
│        │               │               │                  │
│        └───────┬───────┴───────┬───────┘                  │
│                │               │                          │
│         ┌──────▼──────┐ ┌─────▼───────┐ ┌──────────┐    │
│         │  Broker 0   │ │  Broker 1   │ │ Broker 2 │    │
│         │ (Controller)│ │             │ │          │    │
│         └─────────────┘ └─────────────┘ └──────────┘    │
│                                                           │
│  ZooKeeper stores:                                        │
│  - /brokers/ids/* (broker registrations)                  │
│  - /brokers/topics/* (topic configurations)               │
│  - /controller (current controller)                       │
│  - /admin/* (admin operations)                            │
│  - /consumers/* (legacy consumer offsets)                  │
└──────────────────────────────────────────────────────────┘
```

**Limitations of ZooKeeper:**
- Separate system to deploy and manage
- Scaling bottleneck (metadata stored externally)
- Split-brain risks during network partitions
- Additional operational complexity
- Limited to ~200K partitions per cluster

### KRaft Mode (Modern - Recommended)

```
┌──────────────────────────────────────────────────────────┐
│                   KRaft Mode                              │
│                                                           │
│  Controller Quorum (Raft Consensus):                      │
│  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐     │
│  │ Controller 0 │─│ Controller 1 │─│ Controller 2 │     │
│  │  (Leader)    │ │  (Follower)  │ │  (Follower)  │     │
│  └──────┬───────┘ └──────┬───────┘ └──────┬───────┘     │
│         │                │                │               │
│  ┌──────▼──────┐  ┌─────▼───────┐  ┌────▼────────┐     │
│  │  Broker 0   │  │  Broker 1   │  │  Broker 2   │     │
│  └─────────────┘  └─────────────┘  └─────────────┘     │
│                                                           │
│  No ZooKeeper dependency!                                 │
│  Metadata stored in internal __cluster_metadata topic     │
│  Raft consensus for leader election                       │
│  Scales to millions of partitions                         │
└──────────────────────────────────────────────────────────┘
```

### KRaft Configuration

```properties
# KRaft server.properties
process.roles=broker,controller    # Combined mode
# process.roles=broker             # Broker-only mode
# process.roles=controller         # Controller-only mode

node.id=1
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093
controller.listener.names=CONTROLLER

listeners=PLAINTEXT://:9092,CONTROLLER://:9093
inter.broker.listener.name=PLAINTEXT

log.dirs=/var/kafka/data
metadata.log.dir=/var/kafka/metadata
```

### Migration from ZooKeeper to KRaft

```
Migration Steps:
┌──────────────────────────────────────────────────┐
│ Step 1: Upgrade brokers to Kafka 3.5+            │
│ Step 2: Deploy KRaft controllers alongside ZK     │
│ Step 3: Enable migration mode                     │
│ Step 4: Migrate metadata                          │
│ Step 5: Switch brokers to KRaft mode              │
│ Step 6: Decommission ZooKeeper                    │
└──────────────────────────────────────────────────┘
```

```java
// Spring Boot - KRaft connection (same as ZooKeeper)
@Configuration
public class KafkaConfig {

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        // Connection is the same - KRaft is transparent to clients
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092,broker2:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }
}
```

---

## Controller Broker

### What is the Controller?

The controller is a special broker that manages partition leadership and cluster-wide operations.

```
┌──────────────────────────────────────────────────────┐
│              CONTROLLER RESPONSIBILITIES              │
│                                                       │
│  1. Partition Leader Election                         │
│     - When a broker fails, elect new leaders          │
│     - When a new topic is created                     │
│                                                       │
│  2. Replica Management                                │
│     - Track ISR (In-Sync Replicas) changes            │
│     - Handle replica reassignment                     │
│                                                       │
│  3. Topic Management                                  │
│     - Create/delete topics                            │
│     - Modify partition count                          │
│                                                       │
│  4. Broker Lifecycle                                  │
│     - Detect broker failures                          │
│     - Handle broker registration/deregistration       │
│                                                       │
│  5. Config Management                                 │
│     - Distribute configuration changes                │
│     - Dynamic config updates                          │
└──────────────────────────────────────────────────────┘
```

### Leader Election Process

```
Broker 2 fails! Leader Election Process:

Step 1: Controller detects broker failure
┌────────────┐
│ Controller │◄── ZK/KRaft notifies: Broker 2 is dead
└─────┬──────┘
      │
Step 2: Find partitions affected
      │
      ▼
┌─────────────────────────────────────────┐
│ Affected: Topic-A/P2 (leader was Broker2)│
│ ISR was: [2, 0, 1]                       │
└──────────────────────┬──────────────────┘
                       │
Step 3: Pick new leader from ISR
                       │
                       ▼
┌─────────────────────────────────────────┐
│ New leader: Broker 0 (first in ISR)      │
│ New ISR: [0, 1]                          │
└──────────────────────┬──────────────────┘
                       │
Step 4: Notify all brokers
                       │
                       ▼
┌─────────────────────────────────────────┐
│ LeaderAndISR request sent to Broker 0,1  │
│ UpdateMetadata request sent to all       │
│ Clients discover new leader via metadata │
└─────────────────────────────────────────┘
```

---

## Broker Discovery and Bootstrap

### How Clients Find Brokers

```
Client Bootstrap Process:

Step 1: Client has bootstrap.servers=broker1:9092,broker2:9092
┌────────┐         ┌──────────┐
│ Client │────────►│ Broker 1 │
└────┬───┘         └──────────┘
     │
Step 2: Client sends Metadata request
     │
     ▼
┌────────────────────────────────────────┐
│ MetadataResponse:                       │
│  Brokers: [0:host0:9092, 1:host1:9092,  │
│            2:host2:9092]                 │
│  Topics:                                 │
│    orders:                               │
│      P0 -> Leader: Broker0               │
│      P1 -> Leader: Broker1               │
│      P2 -> Leader: Broker2               │
└────────────────────┬───────────────────┘
                     │
Step 3: Client connects directly to partition leaders
                     │
                     ▼
┌────────────────────────────────────────┐
│ Producer sends to Broker0 for P0       │
│ Producer sends to Broker1 for P1       │
│ Producer sends to Broker2 for P2       │
└────────────────────────────────────────┘
```

```java
// Spring Boot bootstrap configuration
spring:
  kafka:
    bootstrap-servers: broker1:9092,broker2:9092,broker3:9092
    # Best practice: list at least 2-3 brokers
    # Client only needs ONE to be reachable to discover the full cluster
```

---

## Storage Architecture

### Log Directory Structure

```
/var/kafka/data/
├── orders-0/                          # Topic "orders", Partition 0
│   ├── 00000000000000000000.log       # Log segment (messages)
│   ├── 00000000000000000000.index     # Offset index
│   ├── 00000000000000000000.timeindex # Time-based index
│   ├── 00000000000053291200.log       # Next segment
│   ├── 00000000000053291200.index
│   ├── 00000000000053291200.timeindex
│   └── leader-epoch-checkpoint
├── orders-1/                          # Topic "orders", Partition 1
│   └── ...
├── __consumer_offsets-0/              # Internal topic for offsets
│   └── ...
├── meta.properties                    # Broker metadata
├── cleaner-offset-checkpoint
├── log-start-offset-checkpoint
├── recovery-point-offset-checkpoint
└── replication-offset-checkpoint
```

### Log Segment Internals

```
Log Segment File (e.g., 00000000000000000000.log):
┌──────────┬──────────┬──────────┬──────────┬─────────┐
│ Record 0 │ Record 1 │ Record 2 │ Record 3 │  ...    │
│ offset=0 │ offset=1 │ offset=2 │ offset=3 │         │
└──────────┴──────────┴──────────┴──────────┴─────────┘

Each Record (RecordBatch):
┌──────────────────────────────────────────────────────┐
│ BaseOffset (8 bytes)                                  │
│ BatchLength (4 bytes)                                 │
│ PartitionLeaderEpoch (4 bytes)                        │
│ Magic (1 byte) = 2                                    │
│ CRC (4 bytes)                                         │
│ Attributes (2 bytes) - compression, timestamp type    │
│ LastOffsetDelta (4 bytes)                              │
│ FirstTimestamp (8 bytes)                               │
│ MaxTimestamp (8 bytes)                                 │
│ ProducerId (8 bytes)                                  │
│ ProducerEpoch (2 bytes)                               │
│ BaseSequence (4 bytes)                                │
│ Records[]                                             │
│   ├─ Length, Attributes, TimestampDelta               │
│   ├─ OffsetDelta, Key, Value, Headers                 │
│   └─ ...                                              │
└──────────────────────────────────────────────────────┘
```

### Segment Rolling Configuration

```properties
# When to create a new segment
log.segment.bytes=1073741824       # 1 GB (default)
log.roll.ms=604800000              # 7 days (default)
log.roll.hours=168                 # Alternative (7 days)

# When to delete old segments
log.retention.hours=168            # 7 days (default)
log.retention.bytes=-1             # Unlimited (default)
log.retention.check.interval.ms=300000  # Check every 5 min

# Compaction settings
log.cleanup.policy=delete          # delete or compact
log.cleaner.enable=true
```

---

## Network Architecture

### Listener Configuration

```properties
# Multiple listeners for different networks
listeners=INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9093,REPLICATION://0.0.0.0:9094

# Advertised listeners (what clients see)
advertised.listeners=INTERNAL://kafka-internal:9092,EXTERNAL://kafka.example.com:9093,REPLICATION://kafka-repl:9094

# Security protocol mapping
listener.security.protocol.map=INTERNAL:PLAINTEXT,EXTERNAL:SSL,REPLICATION:SSL

# Inter-broker communication
inter.broker.listener.name=REPLICATION
```

```
Network Architecture:
┌─────────────────────────────────────────────────────────┐
│                     KAFKA BROKER                         │
│                                                          │
│  ┌─────────────────┐  ┌─────────────────┐              │
│  │ INTERNAL :9092   │  │ EXTERNAL :9093   │              │
│  │ (PLAINTEXT)      │  │ (SSL)            │              │
│  │ Internal apps    │  │ External clients │              │
│  └────────┬────────┘  └────────┬────────┘              │
│           │                     │                        │
│           └─────────┬───────────┘                        │
│                     │                                    │
│              ┌──────▼──────┐                             │
│              │   Acceptor   │                             │
│              └──────┬──────┘                             │
│                     │                                    │
│  ┌──────────────────▼───────────────────┐               │
│  │        Network Thread Pool            │               │
│  │  ┌─────┐  ┌─────┐  ┌─────┐          │               │
│  │  │ NT1 │  │ NT2 │  │ NT3 │          │               │
│  │  └─────┘  └─────┘  └─────┘          │               │
│  └──────────────────┬───────────────────┘               │
│                     │                                    │
│  ┌──────────────────▼───────────────────┐               │
│  │          I/O Thread Pool              │               │
│  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐   │               │
│  │  │ IO1 │ │ IO2 │ │ IO3 │ │ IO4 │   │               │
│  │  └─────┘ └─────┘ └─────┘ └─────┘   │               │
│  └──────────────────────────────────────┘               │
│                                                          │
│  ┌─────────────────┐                                    │
│  │ REPLICATION:9094│  Inter-broker replication           │
│  │ (SSL)           │                                    │
│  └─────────────────┘                                    │
└─────────────────────────────────────────────────────────┘
```

---

## Production Configuration

### Essential Broker Settings

```properties
# ========================
# BROKER IDENTITY
# ========================
broker.id=0
# Or use auto-generation:
# broker.id.generation.enable=true

# ========================
# NETWORK
# ========================
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://kafka-broker-0.example.com:9092
num.network.threads=8          # Increase for high-throughput
num.io.threads=16              # Typically 2x network threads
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600  # 100 MB max request

# ========================
# LOG / STORAGE
# ========================
log.dirs=/data/kafka/log1,/data/kafka/log2   # Multiple dirs for JBOD
num.partitions=6               # Default partitions for new topics
default.replication.factor=3   # Default replication
min.insync.replicas=2          # Minimum ISR for acks=all

# ========================
# RETENTION
# ========================
log.retention.hours=168        # 7 days
log.retention.bytes=-1         # Unlimited
log.segment.bytes=1073741824   # 1 GB segments
log.retention.check.interval.ms=300000

# ========================
# REPLICATION
# ========================
num.replica.fetchers=4
replica.fetch.max.bytes=1048576
replica.lag.time.max.ms=30000

# ========================
# PERFORMANCE
# ========================
compression.type=producer      # Let producer decide
message.max.bytes=1048576      # 1 MB max message
queued.max.requests=500
```

### JVM Configuration

```bash
# Recommended JVM settings for production
export KAFKA_HEAP_OPTS="-Xmx6g -Xms6g"
export KAFKA_JVM_PERFORMANCE_OPTS="-server \
  -XX:+UseG1GC \
  -XX:MaxGCPauseMillis=20 \
  -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:+ExplicitGCInvokesConcurrent \
  -XX:MaxInlineLevel=15 \
  -Djava.awt.headless=true"
```

---

## Spring Boot Connection Configuration

```yaml
# application.yml - Production Spring Boot Kafka Configuration
spring:
  kafka:
    bootstrap-servers: broker1:9092,broker2:9092,broker3:9092
    
    properties:
      # Connection settings
      connections.max.idle.ms: 540000
      request.timeout.ms: 30000
      retry.backoff.ms: 100
      
      # Security (if needed)
      security.protocol: SSL
      ssl.truststore.location: /path/to/truststore.jks
      ssl.truststore.password: ${TRUSTSTORE_PASSWORD}
      ssl.keystore.location: /path/to/keystore.jks
      ssl.keystore.password: ${KEYSTORE_PASSWORD}
    
    producer:
      acks: all
      retries: 3
      batch-size: 16384
      buffer-memory: 33554432
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
    
    consumer:
      group-id: my-service-group
      auto-offset-reset: earliest
      enable-auto-commit: false
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
```

```java
@Configuration
public class KafkaClusterConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // Cluster health check on startup
        configs.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        return new KafkaAdmin(configs);
    }

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name("orders")
                .partitions(6)
                .replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000") // 7 days
                .build();
    }

    // Health check for monitoring
    @Bean
    public HealthIndicator kafkaHealthIndicator(KafkaAdmin kafkaAdmin) {
        return () -> {
            try (AdminClient client = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
                DescribeClusterResult cluster = client.describeCluster();
                int nodeCount = cluster.nodes().get(5, TimeUnit.SECONDS).size();
                return Health.up()
                        .withDetail("clusterId", cluster.clusterId().get(5, TimeUnit.SECONDS))
                        .withDetail("nodeCount", nodeCount)
                        .build();
            } catch (Exception e) {
                return Health.down(e).build();
            }
        };
    }
}
```

---

## Common Mistakes

### Mistake 1: Single Bootstrap Server

```java
// BAD: Single point of failure
config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker1:9092");

// GOOD: Multiple bootstrap servers
config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, 
    "broker1:9092,broker2:9092,broker3:9092");
```

### Mistake 2: Wrong advertised.listeners

```properties
# BAD: Using internal hostname that clients can't resolve
advertised.listeners=PLAINTEXT://kafka-pod-0.kafka-headless.default.svc.cluster.local:9092

# GOOD: Using externally resolvable address
advertised.listeners=INTERNAL://kafka-internal:9092,EXTERNAL://kafka.example.com:9093
```

### Mistake 3: Ignoring Disk I/O

```
# BAD: Using a single slow disk
log.dirs=/mnt/nfs-slow/kafka

# GOOD: Multiple fast SSDs with JBOD
log.dirs=/data/nvme0/kafka,/data/nvme1/kafka,/data/nvme2/kafka
```

### Mistake 4: Default Partition Count Too Low

```properties
# BAD: Default 1 partition (limits parallelism)
num.partitions=1

# GOOD: Higher default for parallelism
num.partitions=6
```

### Mistake 5: Not Setting min.insync.replicas

```properties
# BAD: acks=all but min.insync.replicas=1 (default)
# This means acks=all is same as acks=1 if only leader is in ISR

# GOOD: Pair acks=all with min.insync.replicas=2
min.insync.replicas=2
# Combined with replication.factor=3
```

---

## Performance Considerations

### Sizing Guidelines

```
Rule of Thumb for Broker Sizing:
┌─────────────────────────────────────────────────────┐
│ Throughput Target │ CPU Cores │ Memory │ Disk       │
│──────────────────│──────────│───────│────────────│
│ < 100 MB/s       │ 8 cores  │ 32 GB │ 2 TB SSD   │
│ 100-500 MB/s     │ 16 cores │ 64 GB │ 8 TB SSD   │
│ 500 MB/s - 1 GB/s│ 24 cores │ 128 GB│ 16 TB NVMe │
│ > 1 GB/s         │ 32+ cores│ 256 GB│ 32+ TB NVMe│
└─────────────────────────────────────────────────────┘

Memory allocation:
- JVM Heap: 6-8 GB (don't over-allocate!)
- Page Cache: Remaining memory (this is critical for Kafka performance)
  Kafka relies heavily on OS page cache for read performance
```

### OS Tuning for Kafka

```bash
# File descriptors
ulimit -n 100000

# Virtual memory
echo 'vm.swappiness=1' >> /etc/sysctl.conf
echo 'vm.dirty_background_ratio=5' >> /etc/sysctl.conf
echo 'vm.dirty_ratio=60' >> /etc/sysctl.conf

# Network
echo 'net.core.wmem_default=131072' >> /etc/sysctl.conf
echo 'net.core.rmem_default=131072' >> /etc/sysctl.conf
echo 'net.core.wmem_max=2097152' >> /etc/sysctl.conf
echo 'net.core.rmem_max=2097152' >> /etc/sysctl.conf
echo 'net.ipv4.tcp_window_scaling=1' >> /etc/sysctl.conf

sysctl -p
```

---

## Interview Questions

### Q1: What happens when a Kafka broker goes down?

**Answer:**
When a broker goes down, the controller detects the failure (via ZooKeeper session expiry or KRaft heartbeat timeout). The controller then:
1. Identifies all partitions where the failed broker was the leader
2. For each affected partition, selects a new leader from the ISR (In-Sync Replicas)
3. Sends `LeaderAndISR` requests to the new leaders
4. Sends `UpdateMetadata` requests to all remaining brokers
5. Clients receive `NotLeaderOrFollower` errors and refresh metadata, discovering new leaders

If the failed broker was the only replica in ISR, and `unclean.leader.election.enable=false` (default), the partition becomes unavailable until the broker recovers.

### Q2: Explain the difference between ZooKeeper and KRaft mode.

**Answer:**
- **ZooKeeper mode**: Metadata (broker registrations, topic configs, controller election) is stored in an external ZooKeeper ensemble. The controller broker watches ZooKeeper for changes and propagates them to other brokers.
- **KRaft mode**: Metadata is stored in an internal Kafka topic (`__cluster_metadata`) and managed by a Raft consensus quorum of controller nodes. This eliminates the ZooKeeper dependency, simplifies operations, scales to millions of partitions, and provides faster failover.
- Clients connect identically in both modes (via bootstrap servers).

### Q3: How many brokers do you need in a production cluster?

**Answer:**
At minimum 3 brokers for a production cluster with `replication.factor=3` and `min.insync.replicas=2`. This tolerates 1 broker failure while maintaining full availability. For larger workloads, size based on throughput requirements, number of partitions, retention period, and replication factor. A common formula: `disk_needed = daily_data * retention_days * replication_factor`.

### Q4: What is the Controller Broker's role?

**Answer:**
The controller is one broker elected to manage cluster-wide operations: partition leader election, ISR change handling, topic creation/deletion, broker registration/deregistration, and config distribution. In ZooKeeper mode, only one controller exists. In KRaft mode, a quorum of controllers uses Raft consensus, with one active leader and followers for redundancy.

### Q5: Why should JVM heap for Kafka be limited to 6-8 GB?

**Answer:**
Kafka's performance depends heavily on the OS page cache for reading log segments, not on JVM heap. Over-allocating heap reduces memory available for page cache, which degrades read performance. The heap mainly stores in-flight requests, index structures, and internal state. G1GC with 6-8 GB heap provides good GC pause times. Allocating too much heap (e.g., 32 GB) causes long GC pauses that can trigger broker session timeouts and unnecessary rebalances.

---

## Best Practices Summary

```
Production Broker Checklist:
┌──────────────────────────────────────────────────────┐
│ [ ] Use at least 3 brokers for fault tolerance        │
│ [ ] Set replication.factor=3, min.insync.replicas=2   │
│ [ ] Configure multiple bootstrap servers in clients   │
│ [ ] Use KRaft mode for new clusters (Kafka 3.5+)      │
│ [ ] Separate data and OS disks                        │
│ [ ] Use SSDs or NVMe for Kafka log directories        │
│ [ ] Set JVM heap to 6-8 GB, leave rest for page cache │
│ [ ] Configure multiple log.dirs for JBOD              │
│ [ ] Enable monitoring (JMX, Prometheus)               │
│ [ ] Set up alerts for under-replicated partitions     │
│ [ ] Use separate listeners for internal/external      │
│ [ ] Tune OS settings (file descriptors, vm.swappiness)│
│ [ ] Plan capacity based on throughput and retention    │
│ [ ] Test broker failure scenarios before production    │
└──────────────────────────────────────────────────────┘
```

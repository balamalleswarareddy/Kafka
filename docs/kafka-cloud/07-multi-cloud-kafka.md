# Multi-Cloud and Multi-Region Kafka

## Table of Contents
1. [Introduction](#introduction)
2. [Why Multi-Region?](#why-multi-region)
3. [Architecture Patterns](#architecture-patterns)
4. [Active-Passive](#active-passive)
5. [Active-Active](#active-active)
6. [Replication Tools](#replication-tools)
7. [Conflict Resolution](#conflict-resolution)
8. [Latency Considerations](#latency)
9. [Spring Boot Multi-Region](#spring-boot-multi-region)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Multi-region Kafka deployments provide disaster recovery, geographic data locality, and regulatory compliance. Multi-cloud adds vendor independence. Both add significant complexity — this chapter covers when they're worth it and how to implement them.

---

## Why Multi-Region?

```
Reasons for Multi-Region Kafka:

1. DISASTER RECOVERY
   If Region A goes down, Region B continues serving.
   RPO (Recovery Point Objective): How much data can you lose?
   RTO (Recovery Time Objective): How fast must you recover?

2. DATA LOCALITY
   Regulations require data to stay in specific regions.
   GDPR: EU data in EU regions.
   Data sovereignty laws.

3. LATENCY
   Producers and consumers close to their Kafka cluster.
   US-East users → US-East Kafka.
   EU users → EU-West Kafka.

4. AVAILABILITY
   Tolerate entire region outage.
   99.99% availability requires multi-region.

Architecture:
  ┌───────────────┐                    ┌───────────────┐
  │  US-East      │   Replication      │  EU-West      │
  │  ┌─────────┐  │◄─────────────────►│  ┌─────────┐  │
  │  │  Kafka  │  │   (async)         │  │  Kafka  │  │
  │  │ Cluster │  │                    │  │ Cluster │  │
  │  └─────────┘  │                    │  └─────────┘  │
  │  ┌─────────┐  │                    │  ┌─────────┐  │
  │  │   App   │  │                    │  │   App   │  │
  │  └─────────┘  │                    │  └─────────┘  │
  └───────────────┘                    └───────────────┘
```

---

## Architecture Patterns

### Active-Passive (Simpler)

```
Active-Passive:
  One region handles ALL traffic.
  Second region is a standby with replicated data.

┌──────────────────┐     MM2/CL     ┌──────────────────┐
│  ACTIVE REGION   │───────────────►│ PASSIVE REGION   │
│                  │  (one-way)     │  (standby)       │
│  Producers ✓     │                │  Producers ✗     │
│  Consumers ✓     │                │  Consumers ✗     │
│  Writes ✓        │                │  Writes ✗        │
└──────────────────┘                └──────────────────┘

Failover:
  1. Detect active region failure
  2. Promote passive to active
  3. Redirect traffic (DNS, load balancer)
  4. Consumers resume from replicated offsets

RPO: Depends on replication lag (seconds to minutes)
RTO: Minutes (manual) to seconds (automated)

Pros: Simple, no conflict resolution needed
Cons: Wasted standby resources, RPO > 0
```

### Active-Active (Complex)

```
Active-Active:
  Both regions handle traffic simultaneously.
  Bidirectional replication.

┌──────────────────┐    MM2/CL     ┌──────────────────┐
│   REGION A       │◄──────────────►│   REGION B       │
│                  │  (two-way)     │                  │
│  Producers ✓     │                │  Producers ✓     │
│  Consumers ✓     │                │  Consumers ✓     │
│  Writes ✓        │                │  Writes ✓        │
└──────────────────┘                └──────────────────┘

Challenges:
  - Conflict resolution (same entity updated in both regions)
  - Infinite replication loop prevention
  - Consumer offset synchronization
  - Eventual consistency between regions

Pros: No wasted resources, lowest latency per region
Cons: Complex, requires conflict resolution strategy
```

---

## Replication Tools

```
┌────────────────────┬─────────────────────────────────────────┐
│ Tool               │ Features                                │
├────────────────────┼─────────────────────────────────────────┤
│ MirrorMaker 2      │ Apache Kafka built-in                   │
│                    │ Offset translation                      │
│                    │ Topic config sync                       │
│                    │ Active-active support                   │
│                    │ Runs as Kafka Connect connector         │
├────────────────────┼─────────────────────────────────────────┤
│ Confluent Cluster  │ Confluent-specific                      │
│ Linking            │ Byte-for-byte replication               │
│                    │ Preserves offsets exactly                │
│                    │ Lower latency than MM2                  │
│                    │ Topic-level linking                     │
├────────────────────┼─────────────────────────────────────────┤
│ Confluent          │ Multi-cluster replication               │
│ Replicator         │ Timestamp-based offset translation      │
│                    │ Schema Registry replication             │
│                    │ Commercial license                      │
├────────────────────┼─────────────────────────────────────────┤
│ Uber uReplicator   │ Uber's open-source replicator          │
│                    │ Optimized for large-scale               │
│                    │ Apache Helix-based management           │
└────────────────────┴─────────────────────────────────────────┘
```

---

## Conflict Resolution

```
In active-active, both regions may process the same entity:

Scenario:
  Region A: User updates order to "shipped"
  Region B: User updates order to "cancelled"
  Both events replicate to both regions.

Resolution Strategies:

1. LAST-WRITER-WINS (Timestamp)
   Compare event timestamps.
   Latest timestamp wins.
   Simple but can lose valid updates.

2. REGION OWNERSHIP
   Each entity is "owned" by one region.
   Order ord-123 → owned by Region A.
   Only Region A processes writes for ord-123.
   Routing based on entity ID hash.

3. CONFLICT-FREE REPLICATED DATA TYPES (CRDTs)
   Design data structures that merge automatically.
   Counters: sum of both regions.
   Sets: union of both regions.
   Complex but guarantees convergence.

4. APPLICATION-LEVEL MERGE
   Custom logic to resolve conflicts.
   "If shipped AND cancelled → shipped wins"
   Business-rule driven resolution.
```

---

## Spring Boot Multi-Region

```java
@Configuration
public class MultiRegionKafkaConfig {

    @Value("${kafka.region}")
    private String region;

    @Value("${kafka.local.bootstrap-servers}")
    private String localBootstrapServers;

    @Value("${kafka.remote.bootstrap-servers}")
    private String remoteBootstrapServers;

    @Bean
    public KafkaTemplate<String, String> localKafkaTemplate() {
        return new KafkaTemplate<>(
            createProducerFactory(localBootstrapServers));
    }

    @Bean("remoteKafkaTemplate")
    public KafkaTemplate<String, String> remoteKafkaTemplate() {
        return new KafkaTemplate<>(
            createProducerFactory(remoteBootstrapServers));
    }

    // Route writes to the correct region
    @Bean
    public RegionAwareProducer regionAwareProducer(
            KafkaTemplate<String, String> localKafkaTemplate,
            @Qualifier("remoteKafkaTemplate")
            KafkaTemplate<String, String> remoteKafkaTemplate) {
        return new RegionAwareProducer(
            region, localKafkaTemplate, remoteKafkaTemplate);
    }
}

@Component
@RequiredArgsConstructor
public class RegionAwareProducer {

    private final String localRegion;
    private final KafkaTemplate<String, String> localTemplate;
    private final KafkaTemplate<String, String> remoteTemplate;

    public void send(String topic, String key, String value) {
        // Always produce to local region
        localTemplate.send(topic, key, value);
        // MM2 handles replication to remote region
    }

    public void sendToOwnerRegion(String topic, String key, String value,
            String ownerRegion) {
        if (localRegion.equals(ownerRegion)) {
            localTemplate.send(topic, key, value);
        } else {
            remoteTemplate.send(topic, key, value);
        }
    }
}
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Active-active without conflict resolution | Data corruption | Design conflict resolution strategy |
| Not preventing replication loops | Infinite message multiplication | Configure MM2 topic naming/filtering |
| Assuming synchronous replication | Data loss expectations | Accept async replication and RPO > 0 |
| Not testing region failover | Failover fails when needed | Regular failover drills |
| Underestimating cross-region costs | Surprising bills | Calculate data transfer costs upfront |

---

## Best Practices

1. **Start with active-passive** — add active-active only when needed.
2. **Design for eventual consistency** — cross-region replication is always async.
3. **Test failover regularly** — monthly failover drills.
4. **Implement conflict resolution** before going active-active.
5. **Monitor replication lag** — alert when cross-region lag exceeds RPO.
6. **Use entity-level region ownership** — simplest conflict avoidance.
7. **Calculate cross-region costs** — data transfer is expensive.
8. **Document the failover runbook** — step-by-step, tested.

---

## Interview Questions

### Q1: How would you design a Kafka system that survives an entire AWS region outage?

**Answer**: Deploy Kafka clusters in two AWS regions with MirrorMaker 2 or Cluster Linking for async replication. Use active-passive: one region handles traffic, the other is standby. Applications deploy in both regions. DNS-based failover (Route 53) redirects traffic to the standby region on failure. RTO depends on DNS TTL and application startup. RPO depends on replication lag (typically seconds). For active-active, both regions handle traffic for their geographic users, with bidirectional replication and entity-level region ownership to avoid conflicts.

### Q2: What are the challenges of active-active Kafka across regions?

**Answer**: (1) **Conflict resolution**: Same entity updated in both regions simultaneously. (2) **Replication loops**: Event published in Region A replicates to B, which replicates back to A. (3) **Eventual consistency**: Regions are temporarily out of sync during replication. (4) **Offset management**: Consumer offsets don't directly translate between clusters. (5) **Increased complexity**: More infrastructure, more monitoring, more failure modes. (6) **Cost**: Cross-region data transfer is expensive. For most applications, active-passive provides sufficient availability without these complexities.

---

*Next: [08-cost-optimization.md](./08-cost-optimization.md) - Cloud Kafka Cost Optimization*

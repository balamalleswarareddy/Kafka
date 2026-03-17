# Cloud Kafka Migration Strategies

## Table of Contents
1. [Introduction](#introduction)
2. [Migration Planning](#migration-planning)
3. [MirrorMaker 2 Migration](#mirrormaker2)
4. [Confluent Cluster Linking](#cluster-linking)
5. [Dual-Write Migration](#dual-write)
6. [Topic-by-Topic Migration](#topic-by-topic)
7. [Spring Boot Configuration Changes](#spring-boot-changes)
8. [Verification and Validation](#verification)
9. [Rollback Strategy](#rollback)
10. [Common Mistakes](#common-mistakes)
11. [Best Practices](#best-practices)
12. [Interview Questions](#interview-questions)

---

## Introduction

Migrating Kafka to the cloud requires careful planning to ensure zero data loss, minimal downtime, and the ability to rollback. This chapter covers proven migration strategies.

---

## Migration Planning

```
Migration Planning Checklist:

PRE-MIGRATION:
  □ Inventory all topics (names, configs, partitions)
  □ Inventory all consumer groups and their offsets
  □ Document topic retention policies
  □ Map producer/consumer applications
  □ Calculate data transfer volume and costs
  □ Set up network connectivity (VPC peering)
  □ Provision cloud Kafka cluster
  □ Test connectivity from applications to cloud cluster
  □ Set up monitoring on cloud cluster
  □ Create migration runbook
  □ Schedule maintenance window (if needed)

MIGRATION:
  □ Start data replication (MirrorMaker 2 / Cluster Linking)
  □ Wait for replication to catch up
  □ Migrate consumers (point to cloud cluster)
  □ Verify consumer lag and processing
  □ Migrate producers (point to cloud cluster)
  □ Verify end-to-end flow

POST-MIGRATION:
  □ Monitor for 48+ hours
  □ Verify no data loss (offset comparison)
  □ Decommission replication tool
  □ Decommission old cluster (after grace period)
  □ Update documentation
  □ Update disaster recovery plans
```

---

## MirrorMaker 2 Migration

```
MirrorMaker 2 (MM2) replicates data between Kafka clusters:

┌──────────────┐     MM2      ┌──────────────┐
│ Source Kafka  │─────────────►│ Target Kafka │
│ (On-Premise) │  (replicates │  (Cloud)     │
│              │   topics +   │              │
│              │   offsets +   │              │
│              │   configs)    │              │
└──────────────┘              └──────────────┘

MM2 Features:
  ✓ Replicates topics and data
  ✓ Translates consumer group offsets
  ✓ Preserves topic configurations
  ✓ Supports active-active replication
  ✓ Automatic topic detection

Migration Steps with MM2:
  1. Deploy MM2 between source and target clusters
  2. Configure topic allow-list (or replicate all)
  3. Wait for data to sync (monitor lag)
  4. Translate consumer offsets
  5. Switch consumers to target cluster
  6. Switch producers to target cluster
  7. Shut down MM2
```

### MirrorMaker 2 Configuration

```properties
# mm2.properties
clusters = source, target

source.bootstrap.servers = on-premise-kafka:9092
target.bootstrap.servers = cloud-kafka-bootstrap:9093

# Replication direction
source->target.enabled = true
target->source.enabled = false

# Topic replication
source->target.topics = order.*, payment.*, inventory.*

# Replication settings
replication.factor = 3
sync.topic.configs.enabled = true
sync.topic.acls.enabled = false

# Consumer offset sync
emit.consumer.offsets.enabled = true
emit.consumer.offsets.interval.seconds = 10

# Performance
tasks.max = 4
offset.lag.max = 100
```

---

## Topic-by-Topic Migration

```
Migrate one topic at a time for lowest risk:

Phase 1: Migrate "low-risk" topics first
  ┌─────────┐                    ┌─────────┐
  │analytics│ ──► MM2 ──────────►│analytics│ (cloud)
  │ .events │                    │ .events │
  └─────────┘                    └─────────┘
  Move analytics consumers to cloud.
  Verify. Then move analytics producers.

Phase 2: Migrate "medium-risk" topics
  ┌─────────┐                    ┌─────────┐
  │inventory│ ──► MM2 ──────────►│inventory│ (cloud)
  │ .events │                    │ .events │
  └─────────┘                    └─────────┘

Phase 3: Migrate "critical" topics last
  ┌─────────┐                    ┌─────────┐
  │ order.  │ ──► MM2 ──────────►│ order.  │ (cloud)
  │ events  │                    │ events  │
  └─────────┘                    └─────────┘

Benefits:
  - Lowest risk per migration step
  - Learn from early migrations
  - Easy rollback per topic
  - Gradual confidence building
```

---

## Spring Boot Configuration Changes

```yaml
# Before: On-premise Kafka
spring:
  kafka:
    bootstrap-servers: kafka-broker1:9092,kafka-broker2:9092

# After: Cloud Kafka (e.g., MSK with IAM)
spring:
  kafka:
    bootstrap-servers: ${MSK_BOOTSTRAP_SERVERS}
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: AWS_MSK_IAM
      sasl.jaas.config: >
        software.amazon.msk.auth.iam.IAMLoginModule required;
      sasl.client.callback.handler.class: >
        software.amazon.msk.auth.iam.IAMClientCallbackHandler

# Use environment variables for zero-code migration:
# Just change KAFKA_BOOTSTRAP_SERVERS in your deployment config
```

### Feature Flag Based Migration

```java
@Configuration
public class KafkaConfig {

    @Value("${kafka.migration.use-cloud:false}")
    private boolean useCloud;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> config = new HashMap<>();

        if (useCloud) {
            config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                cloudBootstrapServers);
            config.put("security.protocol", "SASL_SSL");
            // Cloud-specific config...
        } else {
            config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                onPremBootstrapServers);
        }

        return new DefaultKafkaProducerFactory<>(config);
    }
}
```

---

## Verification and Validation

```java
@Component
public class MigrationVerifier {

    // Compare message counts between source and target
    public void verifyTopicReplication(String topic) {
        long sourceCount = getMessageCount(sourceCluster, topic);
        long targetCount = getMessageCount(targetCluster, topic);

        if (sourceCount != targetCount) {
            log.error("Topic {} replication mismatch: source={}, target={}",
                topic, sourceCount, targetCount);
            alertService.critical("Migration verification failed: " + topic);
        } else {
            log.info("Topic {} verified: {} messages", topic, sourceCount);
        }
    }

    // Compare consumer group offsets
    public void verifyConsumerGroupMigration(String groupId) {
        Map<TopicPartition, Long> sourceLag =
            getConsumerLag(sourceCluster, groupId);
        Map<TopicPartition, Long> targetLag =
            getConsumerLag(targetCluster, groupId);

        for (var entry : sourceLag.entrySet()) {
            Long targetPartitionLag = targetLag.get(entry.getKey());
            if (targetPartitionLag == null || targetPartitionLag > entry.getValue() + 100) {
                log.warn("Consumer group {} lag mismatch on {}: source={}, target={}",
                    groupId, entry.getKey(), entry.getValue(), targetPartitionLag);
            }
        }
    }
}
```

---

## Rollback Strategy

```
Rollback Plan:

IF migration fails or issues detected:

1. IMMEDIATE ROLLBACK (< 5 minutes):
   - Switch application config back to source cluster
   - MM2 keeps target synced (one-way replication continues)
   - No data loss if MM2 was running

2. PARTIAL ROLLBACK (specific topics):
   - Keep successful topics on cloud
   - Move failed topics back to on-premise
   - Continue MM2 for remaining topics

3. FULL ROLLBACK (worst case):
   - All apps point back to source cluster
   - Keep MM2 running for future retry
   - Investigate and fix issues
   - Reschedule migration

Prerequisites for safe rollback:
  □ Don't shut down source cluster too early
  □ Keep MM2 running during observation period
  □ Application configs use environment variables
  □ Feature flags for quick switching
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Big-bang migration | High risk, hard to rollback | Migrate topic by topic |
| Shutting down source too early | Can't rollback | Keep source running 2+ weeks |
| Not testing connectivity first | Migration fails at start | Test network before migrating data |
| Ignoring offset translation | Consumers re-read data | Use MM2 offset sync or manual translate |
| Not monitoring during migration | Miss issues | Set up dashboards before starting |
| Forgetting DNS/config propagation | Stale configs | Use env vars, verify all instances updated |

---

## Best Practices

1. **Migrate topic by topic** — lowest risk approach.
2. **Start with non-critical topics** — build confidence.
3. **Keep source cluster running** — at least 2 weeks post-migration.
4. **Use environment variables** for bootstrap servers.
5. **Verify data** — compare message counts and offsets.
6. **Monitor continuously** — dashboards for both clusters during migration.
7. **Have a rollback plan** — tested and documented.
8. **Communicate timeline** — all teams know the migration schedule.

---

## Interview Questions

### Q1: How would you migrate a production Kafka cluster to the cloud with zero downtime?

**Answer**: (1) Set up cloud Kafka cluster with matching topic configurations. (2) Deploy MirrorMaker 2 to replicate all topics from source to target. (3) Wait for MM2 to catch up (zero lag). (4) Enable consumer offset sync. (5) Migrate consumers first — point them to the cloud cluster. Monitor lag. (6) Once consumers are stable, migrate producers. (7) Keep source cluster and MM2 running for 2 weeks as rollback insurance. (8) Decommission source cluster after validation period.

### Q2: What's the riskiest part of a Kafka cloud migration?

**Answer**: Consumer offset translation. When consumers switch from the source to target cluster, they need to resume from the correct position. If offsets are wrong, consumers either re-read data (duplicates) or skip data (loss). MirrorMaker 2's offset sync feature handles this, but it must be verified. Test with a non-critical consumer group first. Always have the ability to reset consumer offsets to a known timestamp as a safety net.

---

*Next: [07-multi-cloud-kafka.md](./07-multi-cloud-kafka.md) - Multi-Cloud Kafka*

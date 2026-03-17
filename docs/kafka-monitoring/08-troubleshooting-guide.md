# Kafka Troubleshooting Guide

## Table of Contents
1. [Introduction](#introduction)
2. [Troubleshooting Methodology](#methodology)
3. [Producer Issues](#producer-issues)
4. [Consumer Issues](#consumer-issues)
5. [Broker Issues](#broker-issues)
6. [Performance Issues](#performance-issues)
7. [Connectivity Issues](#connectivity-issues)
8. [Rebalancing Issues](#rebalancing-issues)
9. [Data Loss Investigation](#data-loss)
10. [Common Error Messages](#error-messages)
11. [Diagnostic Commands](#diagnostic-commands)
12. [Interview Questions](#interview-questions)

---

## Introduction

This is a practical troubleshooting guide for Kafka issues in production. It's designed to be used as a reference during incidents — quickly find the symptom, follow the diagnosis steps, and apply the fix.

---

## Troubleshooting Methodology

```
STEP 1: IDENTIFY the symptom
  What exactly is happening? Be specific.
  "Consumer lag is growing" not "Kafka is broken"

STEP 2: SCOPE the impact
  Which topics? Which consumer groups? Which brokers?
  Is it isolated or widespread?

STEP 3: CORRELATE with recent changes
  Was anything deployed? Config changes? Traffic patterns?
  Check deployment logs and change management.

STEP 4: DIAGNOSE with data
  Check metrics, logs, and Kafka CLI tools.
  Don't guess — look at the data.

STEP 5: FIX and VERIFY
  Apply the fix. Monitor for improvement.
  Document what happened and why.
```

---

## Producer Issues

### Problem: Producer Timeouts

```
Symptom: org.apache.kafka.common.errors.TimeoutException:
         Failed to update metadata after 60000 ms

Diagnosis:
  1. Can producer reach brokers?
     telnet broker-host 9092
  
  2. Is the topic created?
     kafka-topics.sh --describe --topic my-topic \
       --bootstrap-server localhost:9092
  
  3. Are brokers overloaded?
     Check broker request queue size and latency.
  
  4. Is DNS resolving correctly?
     nslookup broker-host

Fix:
  - Check bootstrap.servers configuration
  - Verify network connectivity (firewalls, security groups)
  - If topic doesn't exist, create it or enable auto-creation
  - If brokers overloaded, reduce producer load or scale brokers
```

### Problem: MessageTooLargeException

```
Symptom: org.apache.kafka.common.errors.RecordTooLargeException:
         The message is X bytes when serialized which is larger than
         max.request.size

Diagnosis:
  1. What's the message size?
  2. What's the configured limit?
     - Producer: max.request.size (default: 1MB)
     - Broker: message.max.bytes (default: 1MB)
     - Topic: max.message.bytes

Fix:
  Option A: Reduce message size (recommended)
    - Use compression (snappy, lz4)
    - Use Claim Check pattern (store in S3, send reference)
    - Remove unnecessary fields
  
  Option B: Increase size limits (ALL must match)
    Producer: max.request.size=5242880  (5MB)
    Broker:   message.max.bytes=5242880
    Topic:    max.message.bytes=5242880
    Consumer: max.partition.fetch.bytes=5242880
```

### Problem: Producer Buffer Full

```
Symptom: org.apache.kafka.common.errors.BufferExhaustedException:
         Failed to allocate memory within the configured max blocking time

Diagnosis:
  Producer is creating records faster than sending them.
  1. Check buffer.memory (default: 32MB)
  2. Check max.block.ms (default: 60000ms)
  3. Check broker availability (are sends failing?)

Fix:
  - Increase buffer.memory for bursty workloads
  - Reduce message size or production rate
  - Check broker health (if sends are slow)
  - Enable compression to reduce buffer usage
  - Increase linger.ms and batch.size for better batching
```

---

## Consumer Issues

### Problem: Consumer Lag Growing

```
Diagnosis Checklist:
  □ Is production rate increasing? (traffic spike)
    kafka-consumer-groups.sh --describe --group my-group
    Compare current-offset movement vs log-end-offset movement
  
  □ Are all consumer instances running?
    kubectl get pods -l app=my-consumer
  
  □ Is processing slow? (check downstream)
    Check database latency, external API response times
  
  □ Are there processing errors? (retries consuming time)
    Check application error logs
  
  □ Recent deployment? (new code may be slower)
    Check deployment history
  
  □ GC issues? (long pauses stopping consumption)
    Check GC logs: -XX:+PrintGCDetails

Fix by cause:
  Traffic spike → Scale consumers (add instances)
  Slow processing → Optimize code, add caching
  Downstream slow → Circuit breaker, async processing
  Errors → Fix root cause, check DLT
  GC → Tune heap size, switch to G1/ZGC
```

### Problem: Consumer Rebalance Storm

```
Symptom: Consumers continuously joining and leaving the group.
         Logs show: "Attempt to heartbeat failed since group is rebalancing"

Diagnosis:
  1. Is a consumer crashing and restarting?
     Check pod restarts: kubectl get pods --watch
  
  2. Is processing taking too long? (session timeout)
     max.poll.interval.ms default is 300000 (5 min)
     If processing takes longer, consumer is kicked out
  
  3. Are there network issues? (heartbeat failures)
     session.timeout.ms default is 45000 (45 sec)
  
  4. Is a consumer instance flapping?
     Check health checks and readiness probes

Fix:
  - Increase max.poll.interval.ms if processing is legitimately slow
  - Reduce max.poll.records to process fewer records per poll
  - Fix crashing consumer (check logs for root cause)
  - Use static group membership to reduce rebalance impact:
    group.instance.id=consumer-{hostname}
```

### Problem: Duplicate Message Processing

```
Diagnosis:
  1. Is at-least-once delivery expected? (yes for most configs)
  2. Did a consumer crash before committing offsets?
  3. Was there a rebalance during processing?
  4. Is enable.auto.commit=true with slow processing?

Fix:
  - Implement idempotent consumers (use event ID for dedup)
  - Use manual offset commits (commit AFTER processing)
  - Increase session.timeout.ms to avoid premature rebalance
  - Consider exactly-once semantics (transactional consumer)
  
  Idempotency table:
    CREATE TABLE processed_events (
      event_id VARCHAR PRIMARY KEY,
      processed_at TIMESTAMP
    );
    
    Before processing: IF EXISTS in table → skip
    After processing: INSERT into table + COMMIT offset
```

---

## Broker Issues

### Problem: Under-Replicated Partitions

```
Symptom: UnderReplicatedPartitions metric > 0

Diagnosis:
  1. Is a broker down?
     kafka-metadata.sh --snapshot /var/kafka/meta.properties
  
  2. Is a broker slow (catching up)?
     Check broker I/O and network metrics
  
  3. Is disk full on a broker?
     df -h /var/kafka
  
  4. Network partition between brokers?
     Check connectivity: telnet broker2 9092 from broker1

Fix:
  - Restart failed broker
  - If disk full: increase disk, reduce retention, rebalance partitions
  - If network: fix routing/firewall rules
  - If broker slow: check I/O, upgrade disk, reduce load
  
  Monitor: ISR should recover within minutes.
  If not → deeper investigation needed.
```

### Problem: Leader Election Failures

```
Symptom: Partitions with no leader, produce/consume failing

Diagnosis:
  1. Is there an active controller?
     Check kafka.controller:ActiveControllerCount = 1
  
  2. Are enough replicas in ISR?
     min.insync.replicas vs available brokers
  
  3. KRaft quorum healthy?
     Check controller quorum status

Fix:
  - If no controller: restart controller node
  - If min.insync.replicas > available brokers:
    temporarily reduce min.insync.replicas
    (WARNING: reduces durability guarantee)
  - Bring failed brokers back online ASAP
```

---

## Diagnostic Commands

```bash
# Cluster info
kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Topic details
kafka-topics.sh --describe --topic order.events \
  --bootstrap-server localhost:9092

# Consumer group lag
kafka-consumer-groups.sh --describe --group payment-service \
  --bootstrap-server localhost:9092

# Consumer group state
kafka-consumer-groups.sh --describe --group payment-service \
  --bootstrap-server localhost:9092 --state

# List all consumer groups
kafka-consumer-groups.sh --list --bootstrap-server localhost:9092

# Get earliest and latest offsets
kafka-get-offsets.sh --topic order.events \
  --bootstrap-server localhost:9092

# Consume from beginning (debug)
kafka-console-consumer.sh --topic order.events \
  --from-beginning --max-messages 5 \
  --bootstrap-server localhost:9092

# Consume with headers and metadata
kafka-console-consumer.sh --topic order.events \
  --from-beginning --max-messages 1 \
  --property print.headers=true \
  --property print.timestamp=true \
  --property print.key=true \
  --bootstrap-server localhost:9092

# Reset consumer group offset
# WARNING: This skips messages!
kafka-consumer-groups.sh --group payment-service \
  --topic order.events --reset-offsets --to-latest \
  --execute --bootstrap-server localhost:9092

# Describe cluster
kafka-metadata.sh --snapshot /var/kafka-logs/__cluster_metadata-0/\
  00000000000000000000.log --cluster-id
```

---

## Common Error Messages

```
┌────────────────────────────────────────┬─────────────────────────┐
│ Error                                  │ Likely Cause            │
├────────────────────────────────────────┼─────────────────────────┤
│ LEADER_NOT_AVAILABLE                   │ Leader election in      │
│                                        │ progress, retry         │
├────────────────────────────────────────┼─────────────────────────┤
│ NOT_LEADER_FOR_PARTITION               │ Stale metadata, force   │
│                                        │ metadata refresh        │
├────────────────────────────────────────┼─────────────────────────┤
│ UNKNOWN_TOPIC_OR_PARTITION             │ Topic doesn't exist or  │
│                                        │ hasn't been created yet │
├────────────────────────────────────────┼─────────────────────────┤
│ GROUP_COORDINATOR_NOT_AVAILABLE        │ Coordinator broker down │
│                                        │ or rebalancing          │
├────────────────────────────────────────┼─────────────────────────┤
│ OFFSET_OUT_OF_RANGE                    │ Consumer trying to read │
│                                        │ deleted offset          │
├────────────────────────────────────────┼─────────────────────────┤
│ REBALANCE_IN_PROGRESS                  │ Consumer group rebalanc-│
│                                        │ ing, wait and retry     │
├────────────────────────────────────────┼─────────────────────────┤
│ REQUEST_TIMED_OUT                      │ Network issue or broker │
│                                        │ overloaded              │
├────────────────────────────────────────┼─────────────────────────┤
│ NOT_ENOUGH_REPLICAS                    │ Not enough ISR members  │
│                                        │ for min.insync.replicas │
└────────────────────────────────────────┴─────────────────────────┘
```

---

## Interview Questions

### Q1: A consumer group has been processing normally for months. Suddenly, lag starts growing. Walk through your investigation process.

**Answer**: (1) **Check production rate**: Did it spike? If yes, it's a traffic event — scale consumers. (2) **Check all consumer instances**: Are they running? Any recent restarts? `kubectl get pods`. (3) **Check consumer logs**: Look for errors, slow processing, exceptions. (4) **Check downstream dependencies**: Database latency, external API health. A slow downstream service is the most common cause. (5) **Check recent deployments**: New code might have a performance regression. (6) **Check JVM/resource metrics**: GC pauses, CPU, memory. (7) **Correlation**: Plot production rate, consumption rate, and lag on the same graph. The divergence point tells you when the issue started.

### Q2: You receive an alert that UnderReplicatedPartitions > 0. What do you do?

**Answer**: (1) **Check which partitions**: `kafka-topics.sh --describe` to see which partitions are affected and which broker is the out-of-sync replica. (2) **Check broker health**: Is the lagging broker down? Check `kafka.server:BrokerState`. (3) **Check disk I/O**: The lagging broker might have slow disk. (4) **Check network**: Verify connectivity between brokers. (5) **Check ISR shrink rate**: If ISR is recovering, wait. If it's getting worse, intervene. (6) **If broker is down**: Restart it. (7) **If broker is slow**: Investigate disk, CPU, network. Consider reassigning partitions. (8) **Monitor recovery**: ISR should expand back once the broker catches up.

### Q3: A developer reports that some messages seem to be processed twice. How do you investigate?

**Answer**: (1) **Confirm**: Check the processing logs/database for actual duplicates with the same event ID. (2) **Check consumer commits**: If `enable.auto.commit=true` and processing is slow, a rebalance might cause re-processing. (3) **Check for rebalances**: `kafka-consumer-groups.sh --describe` shows the consumer state. Frequent rebalances = likely cause. (4) **Check max.poll.interval.ms**: If processing exceeds this, the consumer is removed from the group, and another consumer re-reads the same messages. (5) **Fix**: Implement idempotent processing using event IDs. Switch to manual offset commits. Increase `max.poll.interval.ms` if processing is legitimately slow. Consider exactly-once semantics for strict requirements.

---

*This concludes the Monitoring section. Next: [Cloud Kafka](../kafka-cloud/01-cloud-kafka-overview.md)*

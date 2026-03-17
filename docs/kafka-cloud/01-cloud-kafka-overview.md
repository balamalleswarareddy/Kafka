# Cloud Kafka Overview

## Table of Contents
1. [Introduction](#introduction)
2. [Self-Managed vs Managed Kafka](#self-managed-vs-managed)
3. [Cloud Kafka Providers](#cloud-providers)
4. [When to Use Cloud Kafka](#when-to-use)
5. [Cost Comparison](#cost-comparison)
6. [Migration Considerations](#migration-considerations)
7. [Common Mistakes](#common-mistakes)
8. [Best Practices](#best-practices)
9. [Interview Questions](#interview-questions)

---

## Introduction

Running Kafka in production requires significant operational expertise: broker management, monitoring, upgrades, scaling, security, and disaster recovery. Cloud-managed Kafka services offload much of this burden, letting your team focus on building applications rather than managing infrastructure.

---

## Self-Managed vs Managed Kafka

```
┌──────────────────┬──────────────────────┬──────────────────────┐
│ Responsibility   │ Self-Managed         │ Cloud Managed        │
├──────────────────┼──────────────────────┼──────────────────────┤
│ Provisioning     │ You                  │ Provider             │
│ Patching/Updates │ You                  │ Provider             │
│ Monitoring       │ You set up           │ Built-in + you       │
│ Scaling          │ You (manual)         │ Provider (auto/API)  │
│ Backups          │ You                  │ Provider             │
│ Encryption       │ You configure        │ Built-in             │
│ Networking       │ You manage           │ Provider (VPC)       │
│ Authentication   │ You configure        │ Built-in (IAM)       │
│ HA/DR            │ You architect        │ Provider (multi-AZ)  │
│ Application code │ You                  │ You                  │
│ Schema Registry  │ You deploy           │ Provider (included)  │
│ Cost             │ Lower at scale       │ Higher per GB        │
│ Expertise needed │ High                 │ Medium               │
│ Control          │ Full                 │ Limited              │
└──────────────────┴──────────────────────┴──────────────────────┘
```

---

## Cloud Kafka Providers

```
Major Cloud Kafka Offerings:

┌───────────────────────┬────────────────────────────────────────┐
│ Provider              │ Key Features                           │
├───────────────────────┼────────────────────────────────────────┤
│ AWS MSK               │ Apache Kafka on AWS, VPC integration,  │
│                       │ MSK Serverless, IAM auth               │
├───────────────────────┼────────────────────────────────────────┤
│ Confluent Cloud       │ Fully managed by Kafka creators,       │
│                       │ Schema Registry, ksqlDB, Connectors    │
├───────────────────────┼────────────────────────────────────────┤
│ Azure Event Hubs      │ Kafka-compatible (protocol level),     │
│                       │ Native Azure integration               │
├───────────────────────┼────────────────────────────────────────┤
│ GCP Managed Kafka     │ Google-managed Kafka, integrates with  │
│                       │ GCP services, Pub/Sub alternative      │
├───────────────────────┼────────────────────────────────────────┤
│ Aiven for Kafka       │ Multi-cloud managed Kafka,             │
│                       │ Open source focus, any cloud           │
├───────────────────────┼────────────────────────────────────────┤
│ Redpanda Cloud        │ Kafka API-compatible, no JVM,          │
│                       │ Lower latency, simpler ops             │
├───────────────────────┼────────────────────────────────────────┤
│ Upstash Kafka         │ Serverless Kafka, pay-per-message,     │
│                       │ Good for low-throughput workloads      │
└───────────────────────┴────────────────────────────────────────┘
```

---

## When to Use Cloud Kafka

```
Choose CLOUD MANAGED when:
  ✓ Team lacks Kafka operational expertise
  ✓ Speed to production is critical
  ✓ Compliance requires managed infrastructure
  ✓ You want to focus on application development
  ✓ Usage is variable (serverless options)
  ✓ Multi-region is required (built-in replication)

Choose SELF-MANAGED when:
  ✓ High throughput (> 1 GB/s) — cost optimization
  ✓ Need full control over configuration
  ✓ Specific Kafka version requirements
  ✓ On-premises or hybrid requirements
  ✓ Team has strong Kafka expertise
  ✓ Custom plugins or interceptors needed

Choose HYBRID when:
  ✓ Development in cloud, production self-managed
  ✓ Different environments, different requirements
  ✓ Gradual migration to cloud
```

---

## Cost Comparison

```
Monthly Cost Estimate (approximate, varies by region/config):

Small Workload (1 GB/hr, 3 brokers):
  Self-managed (EC2):  ~$500-800/mo  (instances + EBS)
  AWS MSK:             ~$600-1000/mo
  Confluent Cloud:     ~$400-900/mo  (Basic cluster)
  MSK Serverless:      ~$200-500/mo  (pay-per-use)

Medium Workload (10 GB/hr, 6 brokers):
  Self-managed (EC2):  ~$2,000-3,500/mo
  AWS MSK:             ~$2,500-4,000/mo
  Confluent Cloud:     ~$2,000-5,000/mo (Standard)

Large Workload (100 GB/hr, 12+ brokers):
  Self-managed (EC2):  ~$8,000-15,000/mo
  AWS MSK:             ~$12,000-20,000/mo
  Confluent Cloud:     ~$15,000-30,000/mo (Dedicated)

Hidden costs of self-managed:
  + Engineer time for operations (~$10K-20K/mo)
  + Monitoring infrastructure
  + On-call burden
  + Upgrade/patching time
```

---

## Migration Considerations

```
Migrating to Cloud Kafka:

Pre-Migration:
  □ Inventory all topics, configs, and consumer groups
  □ Document retention policies and compaction settings
  □ Map security requirements (ACLs, encryption)
  □ Plan network connectivity (VPC peering, PrivateLink)
  □ Calculate data transfer costs

Migration Strategy:
  1. MirrorMaker 2: Replicate from self-managed to cloud
  2. Dual-write: Producers write to both (use outbox)
  3. Topic-by-topic: Migrate one topic at a time
  4. Consumer-first: Move consumers, then producers

Post-Migration:
  □ Verify all consumer groups are healthy
  □ Confirm no data loss (offset comparison)
  □ Monitor lag and latency
  □ Decommission old cluster
  □ Update documentation
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Choosing cloud without cost analysis | Surprisingly expensive | Calculate total cost including ops |
| Not planning network connectivity | Connection failures | Set up VPC peering/PrivateLink early |
| Ignoring data transfer costs | Unexpected bills | Calculate cross-AZ and cross-region costs |
| Not testing cloud-specific limitations | Feature gaps | Test with cloud provider before committing |
| Big-bang migration | High risk | Migrate incrementally, topic by topic |

---

## Best Practices

1. **Start with a POC** — test the cloud service with your actual workload.
2. **Calculate total cost of ownership** — include ops time for self-managed.
3. **Plan network early** — VPC peering, PrivateLink, DNS configuration.
4. **Use infrastructure as code** — Terraform for consistent provisioning.
5. **Migrate incrementally** — one topic/consumer group at a time.
6. **Monitor during migration** — lag, latency, error rates.
7. **Test disaster recovery** — verify multi-AZ failover works.
8. **Understand provider limitations** — partition limits, retention limits.

---

## Interview Questions

### Q1: When would you recommend self-managed Kafka over a cloud service?

**Answer**: Self-managed when: (1) Throughput is very high (>1 GB/s) where cloud costs become prohibitive. (2) Team has strong Kafka expertise and an existing operations platform. (3) Regulatory requirements mandate on-premises data processing. (4) Need custom Kafka configurations or plugins not supported by cloud providers. (5) Multi-cloud strategy where you want to avoid vendor lock-in. The key factor is total cost of ownership including engineer time — small teams almost always benefit from managed services.

### Q2: How would you migrate from self-managed Kafka to AWS MSK?

**Answer**: (1) Set up MSK cluster with matching topic configurations. (2) Use MirrorMaker 2 to replicate topics from self-managed to MSK. (3) Migrate consumers first — point them to MSK. Monitor lag on both clusters. (4) Once consumers are stable on MSK, redirect producers. (5) Monitor for data consistency. (6) Decommission MirrorMaker 2 and old cluster. Throughout, maintain the ability to rollback to the old cluster.

---

*Next: [02-aws-msk-complete-guide.md](./02-aws-msk-complete-guide.md) - AWS MSK Complete Guide*

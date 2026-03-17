# AWS MSK Complete Guide

## Table of Contents
1. [Introduction](#introduction)
2. [MSK Architecture](#msk-architecture)
3. [Provisioned vs Serverless](#provisioned-vs-serverless)
4. [Setup and Configuration](#setup)
5. [Spring Boot Integration](#spring-boot-integration)
6. [IAM Authentication](#iam-authentication)
7. [Monitoring MSK](#monitoring)
8. [Scaling](#scaling)
9. [Security](#security)
10. [Cost Optimization](#cost-optimization)
11. [Common Mistakes](#common-mistakes)
12. [Best Practices](#best-practices)
13. [Interview Questions](#interview-questions)

---

## Introduction

Amazon Managed Streaming for Apache Kafka (MSK) is AWS's managed Kafka service. It handles broker provisioning, patching, and management while giving you full access to Apache Kafka APIs. MSK offers two deployment models: Provisioned (dedicated brokers) and Serverless (pay-per-use).

---

## MSK Architecture

```
AWS MSK Cluster Architecture:

┌─────────────────────────────────────────────────────────────┐
│                        AWS VPC                              │
│                                                             │
│  ┌─── AZ-1 ────┐  ┌─── AZ-2 ────┐  ┌─── AZ-3 ────┐      │
│  │              │  │              │  │              │      │
│  │  ┌────────┐  │  │  ┌────────┐  │  │  ┌────────┐  │      │
│  │  │Broker 1│  │  │  │Broker 2│  │  │  │Broker 3│  │      │
│  │  │  (EBS) │  │  │  │  (EBS) │  │  │  │  (EBS) │  │      │
│  │  └────────┘  │  │  └────────┘  │  │  └────────┘  │      │
│  │              │  │              │  │              │      │
│  │  ┌────────┐  │  │  ┌────────┐  │  │  ┌────────┐  │      │
│  │  │KRaft   │  │  │  │KRaft   │  │  │  │KRaft   │  │      │
│  │  │Control │  │  │  │Control │  │  │  │Control │  │      │
│  │  └────────┘  │  │  └────────┘  │  │  └────────┘  │      │
│  │              │  │              │  │              │      │
│  └──────────────┘  └──────────────┘  └──────────────┘      │
│                                                             │
│  ┌──────────────────────────────────────────────────────┐   │
│  │                  ENIs (Private IPs)                  │   │
│  └──────────────────────────────────────────────────────┘   │
│                          ▲                                  │
│                          │                                  │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              Your Application (ECS/EKS/EC2)          │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘

Key: Brokers span 3 AZs for high availability.
     Traffic stays within VPC (private networking).
```

---

## Provisioned vs Serverless

```
┌────────────────────┬────────────────────┬────────────────────┐
│ Feature            │ MSK Provisioned    │ MSK Serverless     │
├────────────────────┼────────────────────┼────────────────────┤
│ Pricing            │ Per broker-hour    │ Per GB transferred │
│ Scaling            │ Manual (add brokers│ Automatic          │
│                    │ or increase storage│                    │
│ Max throughput     │ 100s of MB/s       │ 200 MB/s per topic │
│ Partitions         │ Configurable       │ Limited per cluster│
│ Configuration      │ Full control       │ Limited            │
│ Kafka version      │ You choose         │ AWS chooses        │
│ Multi-VPC access   │ VPC Peering        │ IAM + VPC          │
│ Authentication     │ SASL, mTLS, IAM    │ IAM only           │
│ Retention          │ Configurable       │ Up to 24 hours     │
│ Best for           │ High throughput,   │ Variable/low       │
│                    │ full control       │ throughput, simple  │
└────────────────────┴────────────────────┴────────────────────┘

Choose Provisioned: High throughput, need fine-grained control
Choose Serverless: Variable traffic, want simplicity
```

---

## Spring Boot Integration

### MSK Provisioned with IAM Auth

```yaml
# application.yml for MSK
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
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      acks: all
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      auto-offset-reset: earliest
      group-id: ${spring.application.name}
```

### Maven Dependencies

```xml
<!-- AWS MSK IAM Auth -->
<dependency>
    <groupId>software.amazon.msk</groupId>
    <artifactId>aws-msk-iam-auth</artifactId>
    <version>2.0.3</version>
</dependency>
```

---

## IAM Authentication

```
MSK IAM Authentication:

Instead of managing Kafka ACLs and credentials,
use AWS IAM policies to control access.

IAM Policy Example:
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:Connect",
        "kafka-cluster:DescribeCluster"
      ],
      "Resource": "arn:aws:kafka:us-east-1:123456789:cluster/my-msk/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:ReadData",
        "kafka-cluster:DescribeTopic"
      ],
      "Resource": "arn:aws:kafka:us-east-1:123456789:topic/my-msk/*/order.*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:AlterGroup",
        "kafka-cluster:DescribeGroup"
      ],
      "Resource": "arn:aws:kafka:us-east-1:123456789:group/my-msk/*/payment-*"
    }
  ]
}

Benefits:
  ✓ No credential management (uses IAM roles)
  ✓ Fine-grained access (topic/group level)
  ✓ Integrated with AWS SSO, cross-account access
  ✓ Audit via CloudTrail
```

---

## Monitoring MSK

```
MSK Monitoring Levels:

DEFAULT: Basic broker metrics (no cost)
  - BytesInPerSec, BytesOutPerSec
  - MessagesInPerSec
  - ActiveControllerCount

PER_BROKER: Enhanced broker metrics
  - CPU, memory, disk per broker
  - Network throughput per broker
  - Request latency percentiles

PER_TOPIC_PER_BROKER: Most detailed
  - All metrics broken down by topic and broker
  - Most expensive but most useful
  - Recommended for production

CloudWatch Metrics:
  AWS/Kafka namespace
  Key metrics to alert on:
    - OfflinePartitionsCount > 0
    - UnderReplicatedPartitions > 0
    - CpuUser > 80%
    - KafkaDataLogsDiskUsed > 85%
    - EstimatedMaxTimeLag > threshold

Open Monitoring:
  MSK supports Prometheus endpoint
  Scrape brokers directly for Grafana dashboards
```

---

## Scaling

```
MSK Scaling Options:

Vertical (broker size):
  Change instance type: kafka.m5.large → kafka.m5.2xlarge
  ⚠ Requires rolling restart (brief unavailability)

Horizontal (add brokers):
  Add brokers to the cluster
  ⚠ Partitions don't auto-rebalance — use kafka-reassign-partitions

Storage:
  Increase EBS volume size (no downtime)
  Auto-scaling: Set target disk utilization, MSK adds storage
  ⚠ Storage can only be INCREASED, never decreased

Partitions:
  Increase partitions per topic as needed
  ⚠ Partitions can only be INCREASED, never decreased
  ⚠ Increasing partitions breaks key-based ordering
```

---

## Common Mistakes

| Mistake | Impact | Fix |
|---------|--------|-----|
| Not enabling enhanced monitoring | Can't troubleshoot | Enable PER_TOPIC_PER_BROKER |
| Undersized EBS volumes | Disk full, data loss | Enable auto-scaling, start generous |
| Wrong instance type | Performance issues | Load test before production |
| Not enabling encryption | Compliance issues | Enable TLS in transit + at rest |
| No VPC peering for cross-VPC | Can't connect | Set up VPC peering or PrivateLink |
| Ignoring data transfer costs | Surprising bills | Keep producers/consumers in same AZ |

---

## Best Practices

1. **Use IAM authentication** — simpler than managing SASL/SCRAM credentials.
2. **Enable PER_TOPIC_PER_BROKER monitoring** — essential for production.
3. **Enable auto-scaling for storage** — prevent disk-full incidents.
4. **Deploy across 3 AZs** — mandatory for production HA.
5. **Use Provisioned for production** — Serverless for dev/staging.
6. **Set up CloudWatch alarms** — at minimum for offline/under-replicated partitions.
7. **Use Terraform/CDK** for MSK infrastructure.
8. **Test failover** — kill a broker and verify recovery.

---

## Interview Questions

### Q1: What are the key differences between MSK Provisioned and MSK Serverless?

**Answer**: Provisioned gives you dedicated brokers with full configuration control, higher throughput limits, multiple auth options, and configurable retention. You pay per broker-hour. Serverless auto-scales, requires no capacity planning, uses IAM-only auth, has limited configuration, and capped retention. You pay per data transferred. Choose Provisioned for high-throughput production workloads needing fine control; choose Serverless for variable/lower throughput with simpler management.

### Q2: How does MSK IAM authentication work with Spring Boot?

**Answer**: MSK IAM uses AWS credentials (IAM roles) instead of Kafka usernames/passwords. In Spring Boot: (1) Add `aws-msk-iam-auth` dependency. (2) Configure `security.protocol=SASL_SSL`, `sasl.mechanism=AWS_MSK_IAM`, and the IAM callback handler. (3) The IAM auth library automatically uses the application's IAM role (EC2 instance role, ECS task role, or EKS service account) to authenticate with MSK. (4) IAM policies control which topics the application can read/write.

---

*Next: [03-confluent-cloud-guide.md](./03-confluent-cloud-guide.md) - Confluent Cloud Guide*

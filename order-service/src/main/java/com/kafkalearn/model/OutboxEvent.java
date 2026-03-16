// Documentation: docs/architecture/outbox-pattern.md

package com.kafkalearn.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Outbox Event Entity
 * 
 * CRITICAL PATTERN: Outbox Pattern
 * 
 * Problem: Dual-write problem
 * When we need to save to database AND publish to Kafka atomically,
 * we risk inconsistency if one operation fails.
 * 
 * Solution: Outbox Pattern
 * 1. Save business entity and outbox event in SAME database transaction
 * 2. Separate process polls outbox table and publishes to Kafka
 * 3. Mark events as processed after successful Kafka publish
 * 
 * This ensures:
 * - At-least-once delivery
 * - No lost events
 * - Eventual consistency
 * 
 * Production Alternative: Change Data Capture (CDC) with Debezium
 */
@Entity
@Table(name = "outbox_events")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OutboxEvent {

    @Id
    private String id;

    @Column(name = "aggregate_type", nullable = false)
    private String aggregateType;  // e.g., "Order"

    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;    // e.g., order ID

    @Column(name = "event_type", nullable = false)
    private String eventType;      // e.g., "OrderCreated"

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;        // Serialized event

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Boolean processed;

    @Column(name = "processed_at")
    private Instant processedAt;

    @PrePersist
    protected void onCreate() {
        createdAt = Instant.now();
        if (processed == null) {
            processed = false;
        }
    }
}

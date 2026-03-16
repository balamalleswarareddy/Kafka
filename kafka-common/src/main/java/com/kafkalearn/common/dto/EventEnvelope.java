// Documentation: docs/architecture/event-envelope.md

package com.kafkalearn.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;

/**
 * Event Envelope for Metadata
 * 
 * Wraps domain events with additional metadata for:
 * - Tracing and correlation
 * - Debugging and monitoring
 * - Event versioning
 * - Idempotency checks
 * 
 * This pattern is common in production event-driven systems.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EventEnvelope<T> {

    /**
     * Unique event identifier (for idempotency)
     */
    private String eventId;

    /**
     * Event type (e.g., "OrderCreated")
     */
    private String eventType;

    /**
     * Event timestamp
     */
    private Instant timestamp;

    /**
     * Source service that produced the event
     */
    private String source;

    /**
     * Schema/Event version
     */
    private String version;

    /**
     * Correlation ID for tracing across services
     */
    private String correlationId;

    /**
     * The actual event payload
     */
    private T payload;

    /**
     * Additional metadata (e.g., userId, tenantId)
     */
    private Map<String, String> metadata;
}

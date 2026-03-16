// Documentation: docs/architecture/outbox-pattern.md

package com.kafkalearn.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkalearn.common.KafkaTopics;
import com.kafkalearn.events.OrderCreatedEvent;
import com.kafkalearn.model.OutboxEvent;
import com.kafkalearn.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Outbox Event Publisher
 * 
 * CRITICAL COMPONENT: Outbox Pattern Implementation
 * 
 * How it works:
 * 1. Polls outbox table every second for unprocessed events
 * 2. Publishes each event to Kafka
 * 3. Marks event as processed on success
 * 4. If Kafka publish fails, event remains unprocessed for retry
 * 
 * Guarantees:
 * - At-least-once delivery (events may be published multiple times)
 * - No lost events (failures are retried)
 * - Order saved and event published atomically from business perspective
 * 
 * Production Improvements:
 * - Add batch processing
 * - Implement exponential backoff for failed events
 * - Add dead letter mechanism for permanently failed events
 * - Consider using Debezium CDC instead of polling
 * 
 * Alternative: Change Data Capture (CDC)
 * - Debezium captures changes from database transaction log
 * - More efficient than polling
 * - Zero application code for event publishing
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Scheduled(fixedDelayString = "${outbox.polling.interval:1000}")
    @Transactional
    public void publishEvents() {
        List<OutboxEvent> unpublishedEvents = outboxRepository
                .findByProcessedFalseOrderByCreatedAtAsc();

        if (unpublishedEvents.isEmpty()) {
            return;
        }

        log.debug("Found {} unpublished outbox events", unpublishedEvents.size());

        for (OutboxEvent event : unpublishedEvents) {
            try {
                publishEvent(event);
                markAsProcessed(event);
            } catch (Exception e) {
                log.error("Failed to publish outbox event: id={}, error={}",
                        event.getId(), e.getMessage(), e);
                // Event remains unprocessed and will be retried
            }
        }
    }

    private void publishEvent(OutboxEvent outboxEvent) throws Exception {
        String topic = determineTopicFromEventType(outboxEvent.getEventType());
        String key = outboxEvent.getAggregateId();

        // Deserialize Avro event from JSON payload
        OrderCreatedEvent event = objectMapper.readValue(
                outboxEvent.getPayload(), 
                OrderCreatedEvent.class
        );

        // Publish to Kafka synchronously (blocking)
        // In production, consider async with proper error handling
        kafkaTemplate.send(topic, key, event).get();

        log.info("Published outbox event: id={}, type={}, aggregateId={}",
                outboxEvent.getId(), outboxEvent.getEventType(), key);
    }

    private void markAsProcessed(OutboxEvent event) {
        event.setProcessed(true);
        event.setProcessedAt(Instant.now());
        outboxRepository.save(event);
    }

    private String determineTopicFromEventType(String eventType) {
        return switch (eventType) {
            case "OrderCreated" -> KafkaTopics.ORDER_CREATED;
            case "OrderUpdated" -> KafkaTopics.ORDER_UPDATED;
            case "OrderCancelled" -> KafkaTopics.ORDER_CANCELLED;
            default -> throw new IllegalArgumentException("Unknown event type: " + eventType);
        };
    }
}

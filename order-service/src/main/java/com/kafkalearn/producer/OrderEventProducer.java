// Documentation: docs/services/order-service/kafka-producer.md

package com.kafkalearn.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkalearn.common.KafkaTopics;
import com.kafkalearn.events.OrderCreatedEvent;
import com.kafkalearn.events.OrderItem;
import com.kafkalearn.model.OutboxEvent;
import com.kafkalearn.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * Order Event Producer
 * 
 * Demonstrates:
 * 1. Kafka producer with Avro serialization
 * 2. Message key for partitioning (orderId as key)
 * 3. Async send with callback
 * 4. Error handling
 * 
 * KEY CONCEPT: Message Keys
 * - Messages with same key go to same partition
 * - Ensures ordering for messages with same key
 * - Example: All events for same orderId maintain order
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    /**
     * Publish OrderCreatedEvent to Kafka
     * 
     * IMPORTANT: Uses orderId as message key
     * - Ensures all events for same order go to same partition
     * - Maintains ordering per order
     */
    public CompletableFuture<SendResult<String, Object>> publishOrderCreatedEvent(
            com.kafkalearn.model.Order order) {
        
        // Build Avro event
        OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
                .setOrderId(order.getId())
                .setCustomerId(order.getCustomerId())
                .setItems(convertItems(order.getItems()))
                .setTotalAmount(order.getTotalAmount().doubleValue())
                .setTimestamp(Instant.now().toEpochMilli())
                .setEventVersion("1.0")
                .build();

        log.info("Publishing OrderCreatedEvent: orderId={}, customerId={}, amount={}",
                order.getId(), order.getCustomerId(), order.getTotalAmount());

        // Send with orderId as key (for partitioning and ordering)
        CompletableFuture<SendResult<String, Object>> future = 
                kafkaTemplate.send(KafkaTopics.ORDER_CREATED, order.getId(), event);

        // Add callback for monitoring
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Successfully sent OrderCreatedEvent: orderId={}, partition={}, offset={}",
                        order.getId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send OrderCreatedEvent: orderId={}, error={}",
                        order.getId(), ex.getMessage(), ex);
            }
        });

        return future;
    }

    /**
     * Save event to Outbox table (Outbox Pattern)
     * 
     * Called within same transaction as order creation
     * Ensures atomicity between database write and event
     */
    @Transactional
    public void saveToOutbox(com.kafkalearn.model.Order order) {
        try {
            // Build Avro event
            OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
                    .setOrderId(order.getId())
                    .setCustomerId(order.getCustomerId())
                    .setItems(convertItems(order.getItems()))
                    .setTotalAmount(order.getTotalAmount().doubleValue())
                    .setTimestamp(Instant.now().toEpochMilli())
                    .setEventVersion("1.0")
                    .build();

            // Serialize to JSON for outbox storage
            String payload = objectMapper.writeValueAsString(event);

            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .id(UUID.randomUUID().toString())
                    .aggregateType("Order")
                    .aggregateId(order.getId())
                    .eventType("OrderCreated")
                    .payload(payload)
                    .processed(false)
                    .build();

            outboxRepository.save(outboxEvent);
            
            log.debug("Saved OrderCreatedEvent to outbox: orderId={}", order.getId());
            
        } catch (Exception e) {
            log.error("Failed to save event to outbox: orderId={}", order.getId(), e);
            throw new RuntimeException("Failed to save to outbox", e);
        }
    }

    private List<OrderItem> convertItems(List<com.kafkalearn.model.OrderItem> items) {
        return items.stream()
                .map(item -> OrderItem.newBuilder()
                        .setProductId(item.getProductId())
                        .setQuantity(item.getQuantity())
                        .setPrice(item.getPrice().doubleValue())
                        .build())
                .collect(Collectors.toList());
    }
}

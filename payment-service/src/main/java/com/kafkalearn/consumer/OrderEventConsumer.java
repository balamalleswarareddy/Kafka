// Documentation: docs/services/payment-service/order-consumer.md

package com.kafkalearn.consumer;

import com.kafkalearn.common.ConsumerGroups;
import com.kafkalearn.common.KafkaTopics;
import com.kafkalearn.events.OrderCreatedEvent;
import com.kafkalearn.service.PaymentProcessor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Order Event Consumer
 * 
 * DEMONSTRATES:
 * 1. Consumer group pattern
 * 2. Manual offset commit
 * 3. Error handling with DLT
 * 4. Idempotent message processing
 * 
 * KEY CONCEPTS:
 * 
 * Consumer Groups:
 * - Multiple consumer instances can run with same group ID
 * - Kafka distributes partitions among group members
 * - Each partition consumed by only ONE consumer in group
 * - Enables parallel processing and load balancing
 * 
 * Manual Commit:
 * - acknowledge() commits offset after successful processing
 * - If processing fails, offset NOT committed
 * - Message will be redelivered (at-least-once)
 * 
 * Idempotency:
 * - Check if payment already exists for order
 * - Prevents duplicate processing
 * - Essential for at-least-once delivery
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final PaymentProcessor paymentProcessor;

    @KafkaListener(
            topics = KafkaTopics.ORDER_CREATED,
            groupId = ConsumerGroups.PAYMENT_ORDER_PROCESSOR,
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderCreatedEvent(
            @Payload OrderCreatedEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            ConsumerRecord<String, OrderCreatedEvent> record,
            Acknowledgment acknowledgment) {

        log.info("Received OrderCreatedEvent: orderId={}, partition={}, offset={}, key={}",
                event.getOrderId(), partition, offset, record.key());

        try {
            // Process payment (idempotent)
            paymentProcessor.processPayment(event);

            // CRITICAL: Manual commit after successful processing
            // Only commit if processing succeeded
            acknowledgment.acknowledge();

            log.info("Successfully processed and committed: orderId={}, offset={}",
                    event.getOrderId(), offset);

        } catch (Exception e) {
            log.error("Failed to process OrderCreatedEvent: orderId={}, error={}",
                    event.getOrderId(), e.getMessage(), e);

            // DO NOT acknowledge
            // Message will be redelivered according to retry policy
            // Eventually moves to DLT if max retries exceeded
            
            throw e; // Rethrow to trigger retry/DLT logic
        }
    }
}

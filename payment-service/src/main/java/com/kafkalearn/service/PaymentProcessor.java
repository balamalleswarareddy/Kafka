// Documentation: docs/services/payment-service/payment-processor.md

package com.kafkalearn.service;

import com.kafkalearn.common.KafkaTopics;
import com.kafkalearn.events.OrderCreatedEvent;
import com.kafkalearn.events.PaymentFailedEvent;
import com.kafkalearn.events.PaymentProcessedEvent;
import com.kafkalearn.model.Payment;
import com.kafkalearn.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;

/**
 * Payment Processor Service
 * 
 * Business logic for payment processing.
 * 
 * DEMONSTRATES:
 * 1. Idempotent processing (check if payment exists)
 * 2. Publishing success/failure events
 * 3. Transaction management
 * 4. Simulated payment validation
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentProcessor {

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Random random = new Random();

    /**
     * Process payment for order
     * 
     * IMPORTANT: Idempotent operation
     * - Checks if payment already exists
     * - Prevents duplicate processing
     * - Essential for at-least-once delivery
     */
    @Transactional
    public void processPayment(OrderCreatedEvent orderEvent) {
        String orderId = orderEvent.getOrderId().toString();

        // IDEMPOTENCY CHECK
        // If payment already exists, skip processing
        Optional<Payment> existingPayment = paymentRepository.findByOrderId(orderId);
        if (existingPayment.isPresent()) {
            log.warn("Payment already processed for order: {}", orderId);
            return; // Idempotent - safe to skip
        }

        log.info("Processing payment: orderId={}, amount={}",
                orderId, orderEvent.getTotalAmount());

        // Simulate payment validation
        boolean paymentSuccessful = validatePayment(orderEvent);

        if (paymentSuccessful) {
            handleSuccessfulPayment(orderEvent);
        } else {
            handleFailedPayment(orderEvent);
        }
    }

    private void handleSuccessfulPayment(OrderCreatedEvent orderEvent) {
        String orderId = orderEvent.getOrderId().toString();
        String paymentId = "PAY-" + UUID.randomUUID().toString();

        // Save payment record
        Payment payment = Payment.builder()
                .id(paymentId)
                .orderId(orderId)
                .amount(BigDecimal.valueOf(orderEvent.getTotalAmount()))
                .status(Payment.PaymentStatus.COMPLETED)
                .paymentMethod("CREDIT_CARD")
                .build();

        paymentRepository.save(payment);

        // Publish PaymentProcessedEvent
        PaymentProcessedEvent event = PaymentProcessedEvent.newBuilder()
                .setPaymentId(paymentId)
                .setOrderId(orderId)
                .setAmount(orderEvent.getTotalAmount())
                .setPaymentMethod("CREDIT_CARD")
                .setStatus("COMPLETED")
                .setTimestamp(Instant.now().toEpochMilli())
                .setEventVersion("1.0")
                .build();

        kafkaTemplate.send(KafkaTopics.PAYMENT_PROCESSED, orderId, event);

        log.info("Payment processed successfully: paymentId={}, orderId={}",
                paymentId, orderId);
    }

    private void handleFailedPayment(OrderCreatedEvent orderEvent) {
        String orderId = orderEvent.getOrderId().toString();

        // Save failed payment record
        Payment payment = Payment.builder()
                .id("PAY-" + UUID.randomUUID().toString())
                .orderId(orderId)
                .amount(BigDecimal.valueOf(orderEvent.getTotalAmount()))
                .status(Payment.PaymentStatus.FAILED)
                .build();

        paymentRepository.save(payment);

        // Publish PaymentFailedEvent
        PaymentFailedEvent event = PaymentFailedEvent.newBuilder()
                .setOrderId(orderId)
                .setAmount(orderEvent.getTotalAmount())
                .setReason("Insufficient funds")
                .setTimestamp(Instant.now().toEpochMilli())
                .setRetryCount(0)
                .setEventVersion("1.0")
                .build();

        kafkaTemplate.send(KafkaTopics.PAYMENT_FAILED, orderId, event);

        log.warn("Payment failed: orderId={}", orderId);
    }

    /**
     * Simulate payment validation
     * 20% failure rate for demonstration
     */
    private boolean validatePayment(OrderCreatedEvent orderEvent) {
        // Simulate processing delay
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // 80% success rate
        return random.nextDouble() > 0.2;
    }
}

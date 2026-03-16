// Documentation: docs/services/payment-service/main-application.md

package com.kafkalearn;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * Payment Service - Main Application
 * 
 * This microservice demonstrates:
 * 1. Kafka consumer patterns (consumer groups, manual commits)
 * 2. Error handling and retry mechanisms
 * 3. Dead Letter Topic (DLT) pattern
 * 4. Transaction support for Kafka
 * 5. Exactly-once semantics
 * 
 * Port: 8082
 */
@SpringBootApplication
@EnableKafka
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}

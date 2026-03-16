// Documentation: docs/services/order-service/main-application.md

package com.kafkalearn;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Order Service - Main Application
 * 
 * This microservice demonstrates:
 * 1. Kafka Producer patterns (idempotent, transactional)
 * 2. Outbox pattern for reliable event publishing
 * 3. REST API for order management
 * 4. PostgreSQL integration with JPA
 * 
 * Port: 8081
 */
@SpringBootApplication
@EnableKafka
@EnableScheduling  // For Outbox polling
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}

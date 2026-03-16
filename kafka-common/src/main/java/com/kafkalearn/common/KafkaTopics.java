// Documentation: docs/kafka-concepts/topic-naming.md

package com.kafkalearn.common;

/**
 * Kafka Topic Constants
 * 
 * Centralizes all topic names used across the microservices.
 * Follows the naming convention: <domain>.<action>
 * 
 * Why centralized?
 * - Single source of truth
 * - Prevents typos
 * - Easy to refactor
 * - Clear documentation of event flows
 */
public final class KafkaTopics {

    private KafkaTopics() {
        // Prevent instantiation
    }

    // Order Topics
    public static final String ORDER_CREATED = "order.created";
    public static final String ORDER_UPDATED = "order.updated";
    public static final String ORDER_CANCELLED = "order.cancelled";

    // Payment Topics
    public static final String PAYMENT_PROCESSED = "payment.processed";
    public static final String PAYMENT_FAILED = "payment.failed";
    public static final String PAYMENT_RETRY = "payment.retry";

    // Inventory Topics
    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String INVENTORY_RELEASED = "inventory.released";

    // Notification Topics
    public static final String NOTIFICATION_EMAIL = "notification.email";
    public static final String NOTIFICATION_SMS = "notification.sms";

    // Dead Letter Topics
    public static final String PAYMENT_DLT = "payment.dlt";
    public static final String INVENTORY_DLT = "inventory.dlt";

    // Analytics Topics
    public static final String ANALYTICS_ORDER_METRICS = "analytics.order-metrics";
}

// Documentation: docs/kafka-concepts/consumer-groups.md

package com.kafkalearn.common;

/**
 * Kafka Consumer Group Constants
 * 
 * Defines consumer group IDs for all services.
 * 
 * Important Kafka Concept:
 * Consumer groups enable parallel processing and load balancing.
 * Each consumer group maintains its own offset, allowing multiple
 * independent consumers to read the same topic.
 * 
 * Naming Convention: <service-name>-<purpose>-group
 */
public final class ConsumerGroups {

    private ConsumerGroups() {
        // Prevent instantiation
    }

    // Payment Service Consumer Groups
    public static final String PAYMENT_ORDER_PROCESSOR = "payment-order-processor-group";
    public static final String PAYMENT_RETRY_PROCESSOR = "payment-retry-processor-group";

    // Inventory Service Consumer Groups
    public static final String INVENTORY_PAYMENT_PROCESSOR = "inventory-payment-processor-group";

    // Notification Service Consumer Groups
    public static final String NOTIFICATION_EMAIL_SENDER = "notification-email-sender-group";
    public static final String NOTIFICATION_SMS_SENDER = "notification-sms-sender-group";
    public static final String NOTIFICATION_ALL_EVENTS = "notification-all-events-group";

    // Analytics Service Consumer Groups
    public static final String ANALYTICS_STREAM_PROCESSOR = "analytics-stream-processor";
}

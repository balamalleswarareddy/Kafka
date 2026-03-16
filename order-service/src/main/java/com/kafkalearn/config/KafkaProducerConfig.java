// Documentation: docs/kafka-concepts/kafka-configuration.md

package com.kafkalearn.config;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Producer Configuration
 * 
 * Demonstrates production-grade Kafka producer settings:
 * 
 * KEY CONFIGURATIONS:
 * 
 * 1. acks=all
 *    - Producer waits for ALL in-sync replicas to acknowledge
 *    - Highest durability guarantee
 *    - Trade-off: Higher latency
 * 
 * 2. enable.idempotence=true
 *    - Kafka assigns sequence numbers to messages
 *    - Prevents duplicates on retry
 *    - CRITICAL for exactly-once producer semantics
 * 
 * 3. retries=3
 *    - Automatic retry for transient failures
 *    - Idempotence ensures no duplicates
 * 
 * 4. max.in.flight.requests.per.connection=5
 *    - Number of unacknowledged requests
 *    - With idempotence, maintains order even with value > 1
 * 
 * 5. compression.type=snappy
 *    - Reduces network bandwidth
 *    - Trade-off: CPU usage
 * 
 * Alternative Configuration:
 * - For high-throughput, low-latency: acks=1, compression=none
 * - For maximum reliability: acks=all, idempotence=true (current)
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        
        // Bootstrap servers
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // Serializers
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        
        // Reliability settings
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // Performance settings
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        
        // Schema Registry
        configProps.put("schema.registry.url", schemaRegistryUrl);
        
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}

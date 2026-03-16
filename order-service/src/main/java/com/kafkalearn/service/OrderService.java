// Documentation: docs/services/order-service/order-service.md

package com.kafkalearn.service;

import com.kafkalearn.common.dto.OrderItemDto;
import com.kafkalearn.common.dto.OrderRequest;
import com.kafkalearn.common.dto.OrderResponse;
import com.kafkalearn.model.Order;
import com.kafkalearn.model.OrderItem;
import com.kafkalearn.producer.OrderEventProducer;
import com.kafkalearn.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Order Service - Business Logic
 * 
 * Handles order creation with two approaches:
 * 1. Direct Kafka publish (publishOrderCreatedEvent)
 * 2. Outbox pattern (saveToOutbox) - RECOMMENDED for production
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer eventProducer;

    /**
     * Create order with Outbox Pattern
     * 
     * IMPORTANT: Both order save and outbox save happen in same transaction
     * This ensures atomicity - either both succeed or both fail
     */
    @Transactional
    public OrderResponse createOrderWithOutbox(OrderRequest request) {
        log.info("Creating order with outbox pattern: customerId={}", request.getCustomerId());

        // Create order entity
        Order order = buildOrder(request);
        
        // Save order to database
        Order savedOrder = orderRepository.save(order);
        
        // Save event to outbox (same transaction!)
        eventProducer.saveToOutbox(savedOrder);
        
        log.info("Order created with outbox: orderId={}", savedOrder.getId());
        
        return toOrderResponse(savedOrder);
    }

    /**
     * Create order with direct Kafka publish
     * 
     * WARNING: Dual-write problem!
     * If Kafka publish fails after DB save, we have inconsistency.
     * Use outbox pattern for production.
     */
    @Transactional
    public OrderResponse createOrderWithDirectPublish(OrderRequest request) {
        log.info("Creating order with direct publish: customerId={}", request.getCustomerId());

        Order order = buildOrder(request);
        Order savedOrder = orderRepository.save(order);
        
        // Publish to Kafka (outside transaction!)
        // This is the dual-write problem
        eventProducer.publishOrderCreatedEvent(savedOrder);
        
        log.info("Order created with direct publish: orderId={}", savedOrder.getId());
        
        return toOrderResponse(savedOrder);
    }

    public OrderResponse getOrder(String orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));
        return toOrderResponse(order);
    }

    public List<OrderResponse> getCustomerOrders(String customerId) {
        return orderRepository.findByCustomerId(customerId)
                .stream()
                .map(this::toOrderResponse)
                .collect(Collectors.toList());
    }

    private Order buildOrder(OrderRequest request) {
        String orderId = "ORD-" + UUID.randomUUID().toString();
        
        Order order = Order.builder()
                .id(orderId)
                .customerId(request.getCustomerId())
                .totalAmount(request.getTotalAmount())
                .status(Order.OrderStatus.CREATED)
                .build();

        List<OrderItem> items = request.getItems().stream()
                .map(dto -> OrderItem.builder()
                        .order(order)
                        .productId(dto.getProductId())
                        .quantity(dto.getQuantity())
                        .price(dto.getPrice())
                        .build())
                .collect(Collectors.toList());

        order.setItems(items);
        return order;
    }

    private OrderResponse toOrderResponse(Order order) {
        List<OrderItemDto> itemDtos = order.getItems().stream()
                .map(item -> OrderItemDto.builder()
                        .productId(item.getProductId())
                        .quantity(item.getQuantity())
                        .price(item.getPrice())
                        .build())
                .collect(Collectors.toList());

        return OrderResponse.builder()
                .orderId(order.getId())
                .customerId(order.getCustomerId())
                .items(itemDtos)
                .totalAmount(order.getTotalAmount())
                .status(order.getStatus().toString())
                .createdAt(order.getCreatedAt())
                .build();
    }
}

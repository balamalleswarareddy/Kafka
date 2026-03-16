// Documentation: docs/services/order-service/rest-api.md

package com.kafkalearn.controller;

import com.kafkalearn.common.dto.OrderRequest;
import com.kafkalearn.common.dto.OrderResponse;
import com.kafkalearn.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * Order REST Controller
 * 
 * Provides REST API endpoints for order management
 * 
 * Endpoints:
 * POST /api/orders - Create order (uses Outbox pattern)
 * POST /api/orders/direct - Create order (direct Kafka publish)
 * GET /api/orders/{orderId} - Get order by ID
 * GET /api/orders/customer/{customerId} - Get customer orders
 */
@RestController
@RequestMapping("/api/orders")
@Slf4j
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    /**
     * Create order using Outbox Pattern (RECOMMENDED)
     * 
     * curl -X POST http://localhost:8081/api/orders \
     *   -H "Content-Type: application/json" \
     *   -d '{
     *     "customerId": "CUST-001",
     *     "items": [
     *       {"productId": "PROD-001", "quantity": 2, "price": 29.99}
     *     ],
     *     "totalAmount": 59.98
     *   }'
     */
    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(@RequestBody OrderRequest request) {
        log.info("Received order creation request: customerId={}", request.getCustomerId());
        OrderResponse response = orderService.createOrderWithOutbox(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    /**
     * Create order with direct Kafka publish (for comparison)
     * Shows the dual-write problem
     */
    @PostMapping("/direct")
    public ResponseEntity<OrderResponse> createOrderDirect(@RequestBody OrderRequest request) {
        log.info("Received direct order creation request: customerId={}", request.getCustomerId());
        OrderResponse response = orderService.createOrderWithDirectPublish(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable String orderId) {
        OrderResponse response = orderService.getOrder(orderId);
        return ResponseEntity.ok(response);
    }

    @GetMapping("/customer/{customerId}")
    public ResponseEntity<List<OrderResponse>> getCustomerOrders(@PathVariable String customerId) {
        List<OrderResponse> orders = orderService.getCustomerOrders(customerId);
        return ResponseEntity.ok(orders);
    }
}

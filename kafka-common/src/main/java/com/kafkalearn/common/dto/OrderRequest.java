// Documentation: docs/architecture/order-models.md

package com.kafkalearn.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.List;

/**
 * Order Request DTO
 * Used for REST API communication
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderRequest {
    private String customerId;
    private List<OrderItemDto> items;
    private BigDecimal totalAmount;
}

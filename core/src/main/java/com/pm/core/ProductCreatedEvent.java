package com.pm.core;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@AllArgsConstructor
@NoArgsConstructor
@Data
public class ProductCreatedEvent {
    private String productId;
    private String productTitle;
    private BigDecimal productPrice;
    private Integer productQuantity;
}

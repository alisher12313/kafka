package com.pm.kafkatutorjavaguru.service.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreateProductDto {
    private String productId;
    private String title;
    private BigDecimal price;
    private Integer quantity;
}
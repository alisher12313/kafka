package com.pm.kafkatutorjavaguru.controller;

import com.pm.kafkatutorjavaguru.service.ProductService;
import com.pm.kafkatutorjavaguru.service.dto.CreateProductDto;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
@RequestMapping("/product")
public class ProductController {

    private final ProductService service;

    @PostMapping
    public ResponseEntity<?> createProduct(@RequestBody CreateProductDto dto){
        String productId = service.createProduct(dto);
        return ResponseEntity.status(HttpStatus.CREATED).body(productId);
    }
}

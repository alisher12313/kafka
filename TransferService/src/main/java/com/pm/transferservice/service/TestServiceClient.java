package com.pm.transferservice.service;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;

@FeignClient(
        name = "transferservice",
        url = "http://localhost:8090"
)
public interface TestServiceClient {

    @GetMapping("/response/200")
    public ResponseEntity<String> getResponse();
}

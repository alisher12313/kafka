package com.pm.emailnotification.hander;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;

@FeignClient(
        name = "notificationService",
        url = "${clients.test-service.url}"
)
public interface TestServiceClient {

    @GetMapping("/response/200")
    public ResponseEntity<String> checkService();
}

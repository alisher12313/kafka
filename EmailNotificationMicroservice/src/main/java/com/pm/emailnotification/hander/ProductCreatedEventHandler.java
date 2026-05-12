package com.pm.emailnotification.hander;

import com.pm.core.ProductCreatedEvent;
import com.pm.emailnotification.exception.NonRetryableException;
import com.pm.emailnotification.exception.RetryableException;
import com.pm.emailnotification.persistence.entity.ProcessedEventEntity;
import com.pm.emailnotification.persistence.repository.ProcessedEventRepository;
import feign.FeignException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@Slf4j
@KafkaListener(topics = "${app.kafka.topic-name}", groupId = "${spring.kafka.consumer.group-id}")
public class ProductCreatedEventHandler {

    private final TestServiceClient testServiceClient;
    private final ProcessedEventRepository processedEventRepository;

    public ProductCreatedEventHandler(TestServiceClient testServiceClient, ProcessedEventRepository processedEventRepository) {
        this.testServiceClient = testServiceClient;
        this.processedEventRepository = processedEventRepository;
    }

    @KafkaHandler
    @Transactional
    public void handle(
            @Payload ProductCreatedEvent event,
            @Header("messageId") String messageId,
            @Header(KafkaHeaders.RECEIVED_KEY) String messageKey
    ) {
        ProcessedEventEntity processedEventEntity = processedEventRepository.findByMessageId(messageId);
        if (processedEventEntity != null) {
            log.info("Duplicate Message id: {} - {}", event.getProductTitle(), event.getProductId());
            return;
        }
        try{
            ResponseEntity<String> response = testServiceClient.checkService();

            if (response.getStatusCode().value() == HttpStatus.OK.value()) {
                log.info("Received event: {} - {}", event.getProductTitle(), event.getProductId());
            }

        }catch (feign.RetryableException e) {
            log.error("Service is not available: {}", e.getMessage());
            throw new RetryableException(e);
        } catch (FeignException.FeignServerException e) {
            log.error("Server error from external service. Status: {}, Body: {}",
                    e.status(),
                    e.contentUTF8()
            );
            throw new NonRetryableException(e);
        } catch (FeignException.FeignClientException e) {
            log.error("Client error from external service. Status: {}, Body: {}",
                    e.status(),
                    e.contentUTF8()
            );
            throw new NonRetryableException(e);
        } catch (Exception e) {
            log.error("Unexpected error: {}", e.getMessage(), e);
            throw new NonRetryableException(e);
        }

        try{
            processedEventRepository.save(ProcessedEventEntity.builder().messageId(messageId).productId(event.getProductId()).build());
        }catch (DataIntegrityViolationException e){
            log.error(e.getMessage());
            throw new NonRetryableException(e);
        }
    }
}

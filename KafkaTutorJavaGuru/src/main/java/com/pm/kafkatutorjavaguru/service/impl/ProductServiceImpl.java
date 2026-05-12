package com.pm.kafkatutorjavaguru.service.impl;

import com.pm.core.ProductCreatedEvent;
import com.pm.kafkatutorjavaguru.service.ProductService;
import com.pm.kafkatutorjavaguru.service.dto.CreateProductDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProductServiceImpl implements ProductService {

    private final KafkaTemplate<String, ProductCreatedEvent> createdEventKafkaTemplate;

    @Value("${app.kafka.topic-name}")
    private String createTopicName;

    @Override
    public String createProduct(CreateProductDto dto) {
        //TODO: Save to db
        String productId = UUID.randomUUID().toString();

        ProductCreatedEvent event = new ProductCreatedEvent(productId, dto.getTitle(), dto.getPrice(), dto.getQuantity());
        ProducerRecord<String, ProductCreatedEvent> recordMessage = new ProducerRecord<>(createTopicName, productId, event);
        recordMessage.headers().add("messageId", UUID.randomUUID().toString().getBytes());
        CompletableFuture<SendResult<String, ProductCreatedEvent>> future = createdEventKafkaTemplate.send(recordMessage);

        future.whenComplete((res, ex) -> {
            if(ex != null){
                log.error("Failed to send message: {}", ex.getMessage());
            } else {
                var record = res.getRecordMetadata();
                log.info("Message sent successfully{ Topic: {}, Key: {}, Partition: {}, Offset: {}, Timestamp: {}}", record.topic(), res.getProducerRecord().key(), record.partition(), record.offset(), record.timestamp());
            }
        });

        log.info("ProductId: {}", productId);
        return productId;
    }
}

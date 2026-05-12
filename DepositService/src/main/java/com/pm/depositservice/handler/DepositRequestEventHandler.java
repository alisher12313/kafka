package com.pm.depositservice.handler;


import com.pm.core.events.DepositRequestedEvent;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.logging.Logger;

@Component
@KafkaListener(topics = "deposit-money-topic", containerFactory = "kafkaListenerContainerFactory")
@Slf4j
public class DepositRequestEventHandler {
    @KafkaHandler
    public void handle(@Payload DepositRequestedEvent depositRequestedEvent) {
        log.info("Received a new deposit event: {} ", depositRequestedEvent.getAmount());
    }
}

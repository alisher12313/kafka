package com.pm.transferservice.service;

import com.pm.core.events.DepositRequestedEvent;
import com.pm.core.events.WithdrawalRequestedEvent;
import com.pm.transferservice.error.TransferServiceException;
import com.pm.transferservice.model.TransferRestModel;
import com.pm.transferservice.persistence.TransferEntity;
import com.pm.transferservice.persistence.TransferRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.Uuid;
import org.springframework.beans.BeanUtils;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.net.ConnectException;
import java.util.Objects;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransferService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Environment environment;
    private final TestServiceClient testServiceClient;
    private final TransferRepository repository;

    @Transactional(
            transactionManager = "transactionManager",
            rollbackFor = {TransferServiceException.class, ConnectException.class},
            noRollbackFor = {NullPointerException.class}
    )
    public boolean transfer(TransferRestModel transferRestModel){
        TransferEntity transferEntity = new TransferEntity();
        BeanUtils.copyProperties(transferRestModel, transferEntity);

        transferEntity.setId(Uuid.randomUuid().toString());

        repository.save(transferEntity);

        WithdrawalRequestedEvent event = WithdrawalRequestedEvent.builder()
                .senderId(transferRestModel.getSenderId())
                .recepientId(transferRestModel.getRecepientId())
                .amount(transferRestModel.getAmount())
                .build();

        DepositRequestedEvent event2 = DepositRequestedEvent.builder()
                .senderId(transferRestModel.getSenderId())
                .recepientId(transferRestModel.getRecepientId())
                .amount(transferRestModel.getAmount())
                .build();;

        try{
            kafkaTemplate.send(Objects.requireNonNull(environment.getProperty("withdraw-money-topic")), "withdraw-money-topic", event);
            log.info("Sent event to withdrawal-money-topic");

            callRemoteService();

            kafkaTemplate.send(Objects.requireNonNull(environment.getProperty("deposit-money-topic")), "deposit-money-topic", event2);
            log.info("Sent event to deposit-money-topic");
        }catch (Exception e){
            log.error(e.getMessage(), e);
            throw new TransferServiceException(e);
        }

        return true;
    }

    private ResponseEntity<String> callRemoteService() throws Exception {
        ResponseEntity<String> response = testServiceClient.getResponse();

        if(response.getStatusCode().value() == HttpStatus.OK.value()){
            log.info("Received response from mock service: " + response.getBody());
        }

        if (response.getStatusCode().value() == HttpStatus.INTERNAL_SERVER_ERROR.value()) {
            throw new Exception("Destination Microservice not availble");
        }

        return response;
    }
}

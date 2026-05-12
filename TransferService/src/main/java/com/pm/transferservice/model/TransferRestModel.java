package com.pm.transferservice.model;

import lombok.*;

import java.math.BigDecimal;

@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
@Builder
public class TransferRestModel {
    private String senderId;
    private String recepientId;
    private BigDecimal amount;
}

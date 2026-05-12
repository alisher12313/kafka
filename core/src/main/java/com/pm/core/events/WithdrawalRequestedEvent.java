package com.pm.core.events;

import lombok.*;

import java.math.BigDecimal;

@NoArgsConstructor
@AllArgsConstructor
@Builder
@Getter
@Setter
public class WithdrawalRequestedEvent {
    private String senderId;
    private String recepientId;
    private BigDecimal amount;
}

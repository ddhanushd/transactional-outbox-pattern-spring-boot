package com.outbox.transactionaloutboxdemo.entity;

import lombok.Data;

@Data
public class OrderCreatedEvent {
    private Long orderId;

    private String customerId;

    private Double amount;
}

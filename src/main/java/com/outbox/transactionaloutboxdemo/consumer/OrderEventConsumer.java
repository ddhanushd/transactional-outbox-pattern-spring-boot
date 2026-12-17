package com.outbox.transactionaloutboxdemo.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {
    @KafkaListener(
            topics = "order-events",
            groupId = "order-service"
    )
    public void consume(String message) {
        System.out.println("Received order event: " + message);
    }
}

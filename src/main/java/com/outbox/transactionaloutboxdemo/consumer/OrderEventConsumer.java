
package com.outbox.transactionaloutboxdemo.consumer;

import com.outbox.transactionaloutboxdemo.service.InboxService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private final InboxService inboxService;

    public OrderEventConsumer(InboxService inboxService) {
        this.inboxService = inboxService;
    }

    @KafkaListener(
            topics = "order-events",
            groupId = "order-service"
    )
    public void consume(
            String message,
            @Header(KafkaHeaders.RECEIVED_KEY) String eventId) {

        System.out.println("Received event: " + eventId);

        inboxService.processEvent(
                eventId,
                "OrderCreated",
                message
        );
    }
}

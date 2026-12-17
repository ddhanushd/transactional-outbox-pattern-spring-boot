
package com.outbox.transactionaloutboxdemo.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaProducerService {

    private static final String TOPIC = "order-events";

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaProducerService(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<Void> sendMessage(
            String key, String message) {

        return kafkaTemplate.send(TOPIC, key, message)
                .thenAccept(result -> System.out.println(
                        "Event published successfully. Offset: "
                                + result.getRecordMetadata().offset()
                ));
    }
}

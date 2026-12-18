
package com.outbox.transactionaloutboxdemo.publisher;

import com.outbox.transactionaloutboxdemo.entity.OutboxEvent;
import com.outbox.transactionaloutboxdemo.repo.OutboxRepository;
import com.outbox.transactionaloutboxdemo.service.KafkaProducerService;
import com.outbox.transactionaloutboxdemo.service.OutboxStatusService;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class OutboxPublisher {

    private final OutboxRepository outboxRepository;
    private final KafkaProducerService kafkaProducerService;
    private final OutboxStatusService outboxStatusService;

    private final AtomicBoolean processing = new AtomicBoolean(false);

    public OutboxPublisher(
            OutboxRepository outboxRepository,
            KafkaProducerService kafkaProducerService,
            OutboxStatusService outboxStatusService) {

        this.outboxRepository = outboxRepository;
        this.kafkaProducerService = kafkaProducerService;
        this.outboxStatusService = outboxStatusService;
    }

    @Scheduled(fixedDelay = 5000)
    public void publishPendingEvents() {

        if (!processing.compareAndSet(false, true)) {
            return;
        }

        try {
            List<OutboxEvent> events =
                    outboxRepository.findByStatusOrderByIdAsc("NEW");

            if (events.isEmpty()) {
                processing.set(false);
                return;
            }

            List<CompletableFuture<Void>> futures = events.stream()
                    .map(event ->
                            kafkaProducerService.sendMessage(
                                            event.getId().toString(),
                                            event.getPayload()
                                    )
                                    .thenRun(() ->
                                            outboxStatusService.markAsPublished(
                                                    event.getId()
                                            )
                                    )
                                    .exceptionally(exception -> {
                                        System.err.println(
                                                "Failed to publish event "
                                                        + event.getId()
                                                        + ": "
                                                        + exception.getMessage()
                                        );
                                        return null;
                                    })
                    )
                    .toList();

            CompletableFuture.allOf(
                    futures.toArray(new CompletableFuture[0])
            ).whenComplete((result, exception) ->
                    processing.set(false)
            );

        } catch (RuntimeException exception) {
            processing.set(false);
            throw exception;
        }
    }
}

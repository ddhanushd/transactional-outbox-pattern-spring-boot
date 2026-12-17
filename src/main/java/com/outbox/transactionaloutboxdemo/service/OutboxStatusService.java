package com.outbox.transactionaloutboxdemo.service;

import com.outbox.transactionaloutboxdemo.entity.OutboxEvent;
import com.outbox.transactionaloutboxdemo.repo.OutboxRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxStatusService {
    private final OutboxRepository outboxRepository;

    public OutboxStatusService(OutboxRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    @Transactional
    public void markAsPublished(Long eventId) {

        OutboxEvent event = outboxRepository.findById(eventId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Outbox event not found: " + eventId
                        ));

        event.setStatus("PUBLISHED");

        outboxRepository.save(event);
    }
}

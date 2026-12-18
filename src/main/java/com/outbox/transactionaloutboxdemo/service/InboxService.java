
package com.outbox.transactionaloutboxdemo.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.outbox.transactionaloutboxdemo.entity.InboxEvent;
import com.outbox.transactionaloutboxdemo.entity.OrderCreatedEvent;
import com.outbox.transactionaloutboxdemo.entity.Payment;
import com.outbox.transactionaloutboxdemo.repo.InboxRepository;
import com.outbox.transactionaloutboxdemo.repo.PaymentRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
public class InboxService {

    private final InboxRepository inboxRepository;
    private final PaymentRepository paymentRepository;
    private final ObjectMapper objectMapper;

    public InboxService(
            InboxRepository inboxRepository,
            PaymentRepository paymentRepository,
            ObjectMapper objectMapper) {
        this.inboxRepository = inboxRepository;
        this.paymentRepository = paymentRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void processEvent(
            String eventId,
            String eventType,
            String payload) {

        if (inboxRepository.findByEventId(eventId).isPresent()) {
            System.out.println(
                    "Duplicate event detected. Skipping: " + eventId
            );
            return;
        }

        try {
            // Convert JSON payload into Java object
            OrderCreatedEvent event = objectMapper.readValue(
                    payload,
                    OrderCreatedEvent.class
            );

            // Create Inbox record
            InboxEvent inboxEvent = new InboxEvent();
            inboxEvent.setEventId(eventId);
            inboxEvent.setEventType(eventType);
            inboxEvent.setPayload(payload);
            inboxEvent.setStatus("PENDING");
            inboxEvent.setReceivedAt(LocalDateTime.now());

            inboxRepository.save(inboxEvent);

            // Create Payment using actual event data
            Payment payment = new Payment();
            payment.setOrderId(event.getOrderId().toString());
            payment.setCustomerId(event.getCustomerId());
            payment.setAmount(event.getAmount());
            payment.setStatus("CREATED");
            payment.setCreatedAt(LocalDateTime.now());

            paymentRepository.save(payment);

            // Mark Inbox event as processed
            inboxEvent.setStatus("PROCESSED");
            inboxEvent.setProcessedAt(LocalDateTime.now());

            inboxRepository.save(inboxEvent);

            System.out.println(
                    "Payment created successfully for order: "
                            + event.getOrderId()
            );

        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to process order event: " + eventId, e
            );
        }
    }
}

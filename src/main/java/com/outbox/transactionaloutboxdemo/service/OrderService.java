package com.outbox.transactionaloutboxdemo.service;

import com.outbox.transactionaloutboxdemo.entity.Order;
import com.outbox.transactionaloutboxdemo.entity.OutboxEvent;
import com.outbox.transactionaloutboxdemo.repo.OrderRepository;
import com.outbox.transactionaloutboxdemo.repo.OutboxRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
public class OrderService {
    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;

    public OrderService(
            OrderRepository orderRepository,
            OutboxRepository outboxRepository) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
    }

    @Transactional
    public Order createOrder(Order order) {

        // 1. Save order
        order.setStatus("CREATED");

        Order savedOrder =
                orderRepository.save(order);

        // 2. Create event
        OutboxEvent event = new OutboxEvent();

        event.setAggregateType("Order");
        event.setAggregateId(
                savedOrder.getId().toString()
        );
        event.setEventType("OrderCreated");

        event.setPayload(
                "{\"orderId\":" +
                        savedOrder.getId() +
                        ",\"customerId\":\"" +
                        savedOrder.getCustomerId() +
                        "\"}"
        );

        event.setStatus("NEW");
        event.setCreatedAt(LocalDateTime.now());

        // 3. Save event into outbox
        outboxRepository.save(event);

        return savedOrder;
    }
}

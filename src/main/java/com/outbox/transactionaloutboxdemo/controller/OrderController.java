package com.outbox.transactionaloutboxdemo.controller;

import com.outbox.transactionaloutboxdemo.entity.Order;
import com.outbox.transactionaloutboxdemo.service.OrderService;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    public Order createOrder(@RequestBody Order order) {
        return orderService.createOrder(order);
    }
}
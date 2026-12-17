package com.outbox.transactionaloutboxdemo.repo;

import com.outbox.transactionaloutboxdemo.entity.Order;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository  extends JpaRepository<Order, Long> {
}

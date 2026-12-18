package com.outbox.transactionaloutboxdemo.repo;

import com.outbox.transactionaloutboxdemo.entity.Payment;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PaymentRepository extends JpaRepository<Payment, Long> {
}

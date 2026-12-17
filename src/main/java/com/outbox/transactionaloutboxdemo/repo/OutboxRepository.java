package com.outbox.transactionaloutboxdemo.repo;

import com.outbox.transactionaloutboxdemo.entity.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findByStatusOrderByIdAsc(
            String status
    );
}

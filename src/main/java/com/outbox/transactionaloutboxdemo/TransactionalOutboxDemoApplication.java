package com.outbox.transactionaloutboxdemo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class TransactionalOutboxDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(TransactionalOutboxDemoApplication.class, args);
    }

}

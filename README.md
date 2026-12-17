# Transactional Outbox Pattern with Spring Boot, PostgreSQL and Kafka

A hands-on implementation of the **Transactional Outbox Pattern** using Java, Spring Boot, PostgreSQL and Apache Kafka.

The project demonstrates how a service can reliably persist business data and the event representing that change in a single database transaction, then publish the event asynchronously to Kafka.

## Table of Contents

- [Overview](#overview)
- [Why the Transactional Outbox Pattern?](#why-the-transactional-outbox-pattern)
- [Architecture and Event Flow](#architecture-and-event-flow)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Getting Started](#getting-started)
- [Configuration](#configuration)
- [API Usage](#api-usage)
- [Database Tables](#database-tables)
- [How the Implementation Works](#how-the-implementation-works)
- [Verifying the Flow](#verifying-the-flow)
- [Failure Scenarios and Delivery Semantics](#failure-scenarios-and-delivery-semantics)
- [Important Concepts](#important-concepts)
- [Current Scope and Limitations](#current-scope-and-limitations)
- [Possible Improvements](#possible-improvements)

## Overview

In a microservices architecture, a business operation often needs to update a database and publish an event to a message broker.

For example, when an order is created:

1. Save the order in PostgreSQL.
2. Publish an `OrderCreated` event to Kafka.

If the database operation succeeds but Kafka publishing fails, the order exists but downstream services may never learn about it. This is known as the **dual-write problem**.

The Transactional Outbox Pattern addresses this by storing both the business data and its corresponding event in the same local database transaction. A separate publisher reads pending events from the outbox table and publishes them to the message broker.

## Why the Transactional Outbox Pattern?

Directly writing to a database and publishing to Kafka are two independent operations. A regular database transaction does not automatically make the Kafka publish part of the same atomic transaction.

The outbox approach changes the sequence:

- Save the business record.
- Save the event in an outbox table.
- Commit both records in one database transaction.
- Publish the event asynchronously from the outbox.

This ensures that if the business transaction commits, the event is durably recorded and remains available for publication.

## Architecture and Event Flow

```text
                 Client
                   |
                   v
             Order REST API
                   |
                   v
               OrderService
                   |
                   | One PostgreSQL transaction
                   |
          +--------+---------+
          |                  |
          v                  v
      orders table      outbox_events table
                             |
                             | Scheduled polling
                             v
                       OutboxPublisher
                             |
                             v
                      KafkaProducerService
                             |
                             v
                       Kafka: order-events
                             |
                             v
                       OrderEventConsumer
```

### Event lifecycle

1. A client sends a request to `POST /orders`.
2. `OrderService` starts a database transaction.
3. The order is saved in the `orders` table.
4. An `OrderCreated` event is saved in `outbox_events` with status `NEW`.
5. The transaction commits, persisting both records atomically.
6. `OutboxPublisher` periodically looks for events with status `NEW`.
7. The publisher sends each event to the Kafka topic `order-events`.
8. After Kafka acknowledges the send, the event is marked `PUBLISHED`.
9. `OrderEventConsumer`, listening to the topic, receives the event.

> **Important:** `PUBLISHED` means the Kafka broker acknowledged the message. It does not mean that a consumer has completed its business processing.

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 25 | Programming language |
| Spring Boot 4.2.0 | Application framework |
| Spring Data JPA / Hibernate | Database persistence |
| PostgreSQL 16 | Relational database |
| Apache Kafka | Event/message broker |
| Spring for Apache Kafka | Kafka producer and consumer integration |
| Maven | Build and dependency management |
| Docker Compose | Local infrastructure |

## Project Structure

```text
transactional-outbox-demo/
├── docker-compose.yml
├── pom.xml
└── src/
    ├── main/
    │   ├── java/com/outbox/transactionaloutboxdemo/
    │   │   ├── TransactionalOutboxDemoApplication.java
    │   │   ├── controller/
    │   │   │   └── OrderController.java
    │   │   ├── entity/
    │   │   │   ├── Order.java
    │   │   │   └── OutboxEvent.java
    │   │   ├── publisher/
    │   │   │   └── OutboxPublisher.java
    │   │   ├── repo/
    │   │   │   ├── OrderRepository.java
    │   │   │   └── OutboxRepository.java
    │   │   ├── service/
    │   │   │   ├── KafkaProducerService.java
    │   │   │   ├── OrderService.java
    │   │   │   └── OutboxStatusService.java
    │   │   └── consumer/
    │   │       └── OrderEventConsumer.java
    │   └── resources/
    │       └── application.yaml
    └── test/
```

## Prerequisites

Install the following:

- JDK 25
- Docker Desktop
- Maven (or use the included Maven wrapper)
- PowerShell on Windows, or a terminal on another operating system

The supplied Docker Compose configuration is used to run PostgreSQL and Kafka locally.

## Getting Started

### 1. Clone the repository

```powershell
git clone <YOUR_REPOSITORY_URL>
cd transactional-outbox-demo
```

Replace `<YOUR_REPOSITORY_URL>` with the repository URL.

### 2. Start PostgreSQL and Kafka

From the project root:

```powershell
docker compose up -d
```

Check that the containers are running:

```powershell
docker ps
```

The project configuration expects:

- PostgreSQL at `localhost:5432`
- Kafka at `localhost:9092`

### 3. Create the Kafka topic

If the topic has not already been created, run:

```powershell
docker exec -it outbox-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create `
  --topic order-events `
  --partitions 1 `
  --replication-factor 1
```

List topics to verify:

```powershell
docker exec -it outbox-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --list
```

> The command above assumes the Kafka container is named `outbox-kafka` and uses the Kafka CLI path shown. If your `docker-compose.yml` uses different container names or paths, adjust the command accordingly.

### 4. Configure the application

Review `src/main/resources/application.yaml`.

The local configuration should point to the PostgreSQL and Kafka addresses used by Docker Compose. For example:

```yaml
spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/outboxdb
    username: postgres
    password: postgres

  jpa:
    hibernate:
      ddl-auto: update
    show-sql: true

  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
    consumer:
      group-id: order-service
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer

server:
  port: 8080
```

Use environment variables or a secrets manager for credentials outside local development. Do not commit production passwords.

### 5. Start the Spring Boot application

On Windows PowerShell:

```powershell
.\mvnw.cmd spring-boot:run
```

Alternatively, if Maven is installed:

```powershell
mvn spring-boot:run
```

The application is available at `http://localhost:8080`.

## API Usage

### Create an order

**Endpoint:** `POST /orders`

**Content-Type:** `application/json`

PowerShell example:

```powershell
Invoke-RestMethod `
  -Uri "http://localhost:8080/orders" `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"customerId":"CUST001","amount":1500.00}'
```

Example response (the generated ID may differ):

```json
{
  "id": 1,
  "customerId": "CUST001",
  "amount": 1500.00,
  "status": "CREATED"
}
```

Creating an order results in:

- An order row in PostgreSQL.
- An outbox event with type `OrderCreated` and status `NEW`.
- Asynchronous publication to Kafka by the scheduled publisher.
- A status update to `PUBLISHED` after successful Kafka acknowledgement.
- Receipt by the Kafka consumer.

## Database Tables

Hibernate creates or updates the tables based on the JPA entities in the current local configuration.

### `orders`

Stores business order data.

| Column | Description |
|---|---|
| `id` | Generated order ID |
| `customer_id` | Customer identifier |
| `amount` | Order amount |
| `status` | Order status |

### `outbox_events`

Stores events that need to be published.

| Column | Description |
|---|---|
| `id` | Generated event ID |
| `aggregate_type` | Business entity type, such as `Order` |
| `aggregate_id` | ID of the related business entity |
| `event_type` | Event name, such as `OrderCreated` |
| `payload` | Event payload |
| `status` | Publication status, such as `NEW` or `PUBLISHED` |
| `created_at` | Event creation timestamp |

Check outbox records:

```sql
SELECT id, aggregate_id, event_type, status
FROM outbox_events
ORDER BY id;
```

Example:

```text
 id | aggregate_id | event_type  |  status
----+--------------+-------------+-----------
  1 | 1            | OrderCreated| PUBLISHED
```

## How the Implementation Works

### 1. Atomic business operation

`OrderService.createOrder()` uses `@Transactional` to save the order and its outbox event in the same PostgreSQL transaction.

If either database operation fails, the transaction rolls back. This is the central guarantee of the pattern.

### 2. Scheduled polling

`OutboxPublisher` uses Spring's `@Scheduled` mechanism to periodically find events with status `NEW`.

The current implementation polls at a five-second fixed delay.

### 3. Kafka publication

`KafkaProducerService` sends the event payload to the `order-events` topic using `KafkaTemplate`.

The order's aggregate ID is used as the Kafka message key.

### 4. Publication status

After the Kafka send completes successfully, `OutboxStatusService` updates the event status to `PUBLISHED`.

If publication fails, the event is not marked `PUBLISHED` and can be attempted again by a later poll.

### 5. Kafka consumption

`OrderEventConsumer` uses `@KafkaListener` to listen to `order-events`. In this learning project, it prints the received event to the application console.

## Verifying the Flow

### Watch Kafka messages

Open another terminal and run:

```powershell
docker exec -it outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events `
  --from-beginning
```

After creating an order, the consumer should display a payload similar to:

```json
{"orderId":1,"customerId":"CUST001"}
```

The exact payload depends on the order created and the current event serialization in `OrderService`.

### Verify the outbox status

Connect to PostgreSQL:

```powershell
docker exec -it outbox-postgres psql -U postgres -d outboxdb
```

Then run:

```sql
SELECT id, aggregate_id, event_type, status
FROM outbox_events
ORDER BY id;
```

Expected status after successful publication:

```text
PUBLISHED
```

Also check the Spring Boot application console for the consumer log:

```text
Received order event: {"orderId":1,"customerId":"CUST001"}
```

## Failure Scenarios and Delivery Semantics

### Database transaction fails

If saving the order or outbox event fails, the database transaction rolls back. Neither record is committed.

### Kafka is unavailable

The order and outbox event can still be committed. The event remains `NEW` when publication fails and can be retried when Kafka is available.

### Kafka acknowledges, but the application crashes before the status update

The event may remain `NEW` even though Kafka already received it. A later publisher run may publish it again.

This means duplicate messages are possible.

### Delivery guarantee

The Transactional Outbox Pattern with this publishing approach generally provides **at-least-once delivery**, not exactly-once delivery.

Consumers should be idempotent so that duplicate messages do not cause duplicate business effects.

## Important Concepts

| Concept | Explanation |
|---|---|
| Dual-write problem | Risk of inconsistency when writing to a database and message broker independently |
| Atomicity | The order and its outbox event are committed together in one database transaction |
| Outbox table | Durable storage for events awaiting publication |
| Publisher | Reads pending outbox events and sends them to the broker |
| Eventual consistency | Downstream services become consistent asynchronously |
| At-least-once delivery | A message may be delivered more than once |
| Idempotent consumer | Handles duplicate messages without repeating business effects |
| CDC | Change Data Capture; an alternative to polling that reads database changes from the transaction log |

## Current Scope and Limitations

This repository is a learning implementation focused on understanding the core Transactional Outbox Pattern.

Implemented:

- Order creation REST API.
- Atomic persistence of order and outbox event.
- Scheduled polling of unpublished events.
- Kafka event publishing.
- Publication status update.
- Kafka event consumer.
- Local end-to-end verification.

Not implemented as production-grade features:

- Database row claiming or locking for multiple publisher instances.
- Durable retry policy with backoff and maximum attempts.
- Dead Letter Queue (DLQ).
- Idempotent consumer with a processed-events table.
- Outbox retention, cleanup or archival.
- Comprehensive automated integration and failure-recovery tests.
- Production secrets and deployment configuration.

The in-process `AtomicBoolean` in the publisher only prevents overlapping runs within one application instance. It does not coordinate multiple application instances.

## Possible Improvements

For a production-oriented extension, consider:

1. Add an event ID to the event payload and implement an idempotent consumer.
2. Add retry counters, retry scheduling and backoff.
3. Route repeatedly failing messages to a Dead Letter Topic.
4. Use PostgreSQL row claiming, such as `FOR UPDATE SKIP LOCKED`, to coordinate multiple publishers.
5. Consider Change Data Capture with Debezium for higher-throughput event publishing.
6. Add integration tests for database rollback, Kafka unavailability, duplicate delivery and application restarts.
7. Add structured logging, metrics and monitoring.
8. Configure database migrations and production-safe schema management.

---

## Key Takeaway

The most important idea behind the Transactional Outbox Pattern is:

**Save the business data and the event in the same database transaction. Publish the event asynchronously from the outbox table.**

This avoids losing the event when the database transaction commits but the message broker is temporarily unavailable, without requiring a distributed transaction between the database and broker.

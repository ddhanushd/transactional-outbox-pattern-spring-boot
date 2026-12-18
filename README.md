# Transactional Outbox and Inbox Patterns with Spring Boot, PostgreSQL and Kafka

A hands-on implementation of the **Transactional Outbox and Inbox Patterns** using Java, Spring Boot, PostgreSQL and Apache Kafka.

This project demonstrates how to reliably publish events from a database transaction using the Outbox Pattern and how to safely consume duplicate events using the Inbox Pattern.

It covers two important challenges in event-driven microservices:

- **Outbox Pattern:** Prevents business data from being committed without durably recording its corresponding event.
- **Inbox Pattern:** Prevents duplicate event delivery from causing duplicate business processing.

The project uses an Order and Payment example to demonstrate both patterns.

## Table of Contents

- [Overview](#overview)
- [Why Outbox and Inbox Patterns?](#why-outbox-and-inbox-patterns)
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
- [Testing Duplicate Event Handling](#testing-duplicate-event-handling)
- [Failure Scenarios and Delivery Semantics](#failure-scenarios-and-delivery-semantics)
- [Important Concepts](#important-concepts)
- [Current Scope and Limitations](#current-scope-and-limitations)
- [Possible Improvements](#possible-improvements)

## Overview

In an event-driven microservices architecture, services communicate with each other using events through a message broker such as Apache Kafka.

For example, when an order is created:

1. The Order Service saves the order in PostgreSQL.
2. The Order Service records an `OrderCreated` event.
3. The event is published to Kafka.
4. The Payment Service consumes the event.
5. The Payment Service creates a payment record.

However, this process introduces two important challenges.

**1. The Dual-Write Problem**

What happens if the order is successfully saved in the database, but publishing the event to Kafka fails?

The order exists, but downstream services may never receive the event.

The Transactional Outbox Pattern solves this problem.

**2. Duplicate Event Processing**

What happens if Kafka delivers the same event more than once?

Without duplicate protection, the Payment Service might create multiple payment records for the same order.

The Transactional Inbox Pattern solves this problem by recording processed event IDs and checking them before processing an event again.

## Why Outbox and Inbox Patterns?

### Transactional Outbox Pattern

Directly saving business data to a database and publishing an event to Kafka are two independent operations.

A normal PostgreSQL transaction does not automatically make the Kafka publish part of the same atomic transaction.

The Outbox Pattern changes the process:

1. Save the business record.
2. Save the corresponding event in the Outbox table.
3. Commit both records in one database transaction.
4. A separate publisher reads pending events.
5. Publish the events to Kafka.
6. Update the event status after successful publication.

This ensures that when the business transaction commits, the event is also durably recorded and can be published later.

### Transactional Inbox Pattern

Kafka can deliver the same event more than once, for example, when a consumer processes an event but fails before its offset is committed.

The Inbox Pattern prevents duplicate business processing.

The process is:

1. Receive the event from Kafka.
2. Extract its unique event ID.
3. Check whether the event ID already exists in the Inbox table.
4. If it exists, skip processing.
5. Otherwise, save the event in the Inbox table.
6. Perform the business operation.
7. Mark the Inbox event as processed.
8. Commit the Inbox record and business operation in one database transaction.

This helps ensure that duplicate deliveries do not create duplicate business effects during normal processing.

## Architecture and Event Flow

The project demonstrates the following architecture:

```text
                  CLIENT
                    |
                    v
              ORDER REST API
                    |
                    v
                OrderService
                    |
              PostgreSQL DB
               /          \
              v            v
          orders       outbox_events
                            |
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
                            |
                            v
                       InboxService
                            |
                     PostgreSQL DB
                       /        \
                      v          v
                inbox_events   payments
```

**Note:** This is a learning implementation. Both the Order and Payment processing components run inside one Spring Boot application and use the same PostgreSQL database. In a real microservices architecture, the Order Service and Payment Service would normally own separate databases.

### Event lifecycle

1. A client sends a request to `POST /orders`.
2. `OrderService` starts a database transaction.
3. The order is saved in the `orders` table.
4. An `OrderCreated` event is saved in `outbox_events` with status `NEW`.
5. Both records are committed in the same database transaction.
6. `OutboxPublisher` periodically searches for events with status `NEW`.
7. The publisher sends the event to Kafka using the Outbox event ID as the Kafka message key.
8. After Kafka acknowledges the send, the Outbox event is marked `PUBLISHED`.
9. `OrderEventConsumer` receives the Kafka message.
10. The consumer extracts the event ID from the Kafka message key.
11. `InboxService` checks whether the event has already been processed.
12. If it is a new event, the Inbox record is saved.
13. Payment information is created using the event payload.
14. The Inbox event is marked `PROCESSED`.
15. The Inbox record and payment record are committed in one database transaction.

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 25 | Programming language |
| Spring Boot 4.2.0 | Application framework |
| Spring Data JPA / Hibernate | Database persistence |
| PostgreSQL 16 | Relational database |
| Apache Kafka | Event/message broker |
| Spring for Apache Kafka | Kafka producer and consumer integration |
| Jackson | JSON serialization and deserialization |
| Maven | Build and dependency management |
| Docker Compose | Local infrastructure |

## Project Structure

```text
transactional-outbox-demo/
├── docker-compose.yml
├── pom.xml
└── src/
    └── main/
        ├── java/com/outbox/transactionaloutboxdemo/
        │   ├── TransactionalOutboxDemoApplication.java
        │   ├── config/
        │   │   └── JacksonConfig.java
        │   ├── controller/
        │   │   └── OrderController.java
        │   ├── consumer/
        │   │   └── OrderEventConsumer.java
        │   ├── entity/
        │   │   ├── Order.java
        │   │   ├── OutboxEvent.java
        │   │   ├── InboxEvent.java
        │   │   ├── Payment.java
        │   │   └── OrderCreatedEvent.java
        │   ├── publisher/
        │   │   └── OutboxPublisher.java
        │   ├── repo/
        │   │   ├── OrderRepository.java
        │   │   ├── OutboxRepository.java
        │   │   ├── InboxRepository.java
        │   │   └── PaymentRepository.java
        │   └── service/
        │       ├── OrderService.java
        │       ├── OutboxStatusService.java
        │       ├── KafkaProducerService.java
        │       └── InboxService.java
        └── resources/
            └── application.yaml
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
git clone https://github.com/ddhanushd/transactional-outbox-pattern-spring-boot.git

cd transactional-outbox-pattern-spring-boot
```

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

The command assumes the Kafka container is named `outbox-kafka` and uses the Kafka CLI path shown. Adjust it if your Docker configuration differs.

### 4. Configure the application

Review `src/main/resources/application.yaml`.

The local configuration should point to the PostgreSQL and Kafka addresses used by Docker Compose.

Example:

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
$env:JAVA_TOOL_OPTIONS="-Duser.timezone=Asia/Kolkata"

.\mvnw.cmd spring-boot:run
```

Alternatively, if Maven is installed:

```powershell
$env:JAVA_TOOL_OPTIONS="-Duser.timezone=Asia/Kolkata"

mvn spring-boot:run
```

The application is available at:

```text
http://localhost:8080
```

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
- An Outbox event with type `OrderCreated` and status `NEW`.
- Asynchronous publication to Kafka.
- An Outbox status update to `PUBLISHED` after successful Kafka acknowledgement.
- Receipt of the event by the Kafka consumer.
- An Inbox record for the event.
- Creation of a payment record.
- An Inbox status update to `PROCESSED`.

## Database Tables

Hibernate creates or updates the tables based on the JPA entities in the current local configuration.

### 1. `orders`

Stores business order data.

| Column | Description |
|---|---|
| `id` | Generated order ID |
| `customer_id` | Customer identifier |
| `amount` | Order amount |
| `status` | Order status |

### 2. `outbox_events`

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

### 3. `inbox_events`

Stores received events and tracks their processing status.

| Column | Description |
|---|---|
| `id` | Generated primary key |
| `event_id` | Unique Kafka event identifier |
| `event_type` | Event name |
| `payload` | Received event payload |
| `status` | Processing status, such as `PENDING` or `PROCESSED` |
| `received_at` | Event received timestamp |
| `processed_at` | Event processing timestamp |

**Important:** The `event_id` column has a unique constraint. This prevents multiple Inbox records from being committed with the same event ID.

### 4. `payments`

Stores payment information created from the order event.

| Column | Description |
|---|---|
| `id` | Generated payment ID |
| `order_id` | Related order ID |
| `customer_id` | Customer identifier |
| `amount` | Payment amount |
| `status` | Payment status |
| `created_at` | Payment creation timestamp |

## How the Implementation Works

### Part 1: Transactional Outbox Pattern

#### 1. Atomic business operation

`OrderService.createOrder()` uses `@Transactional` to save the order and its corresponding Outbox event in the same PostgreSQL transaction.

If either database operation fails, the transaction rolls back.

This ensures that the order and its event are persisted together.

#### 2. Scheduled polling

`OutboxPublisher` uses Spring's `@Scheduled` mechanism to periodically find events with status `NEW`.

The current implementation polls at a five-second fixed delay.

#### 3. Kafka publication

`KafkaProducerService` sends the event payload to the `order-events` topic using `KafkaTemplate`.

The Outbox event ID is used as the Kafka message key.

This gives the consumer a stable event identifier for Inbox deduplication.

#### 4. Publication status

After Kafka successfully acknowledges the send, `OutboxStatusService` updates the event status to `PUBLISHED`.

If publication fails, the event is not marked `PUBLISHED` and can be attempted again by a later poll.

#### 5. Kafka consumption

`OrderEventConsumer` uses `@KafkaListener` to listen to the `order-events` topic.

It receives:

- The event payload.
- The event ID from the Kafka message key.

It then passes these values to `InboxService`.

### Part 2: Transactional Inbox Pattern

#### 1. Receive the event

`OrderEventConsumer` receives the event from Kafka and extracts its event ID from the Kafka message key.

#### 2. Check for duplicate events

`InboxService.processEvent()` checks whether the event ID already exists in the `inbox_events` table.

If the event already exists, processing is skipped.

Example console output:

```text
Duplicate event detected. Skipping: 6
```

#### 3. Convert JSON into a Java object

The event payload is converted into an `OrderCreatedEvent` Java object using Jackson's `ObjectMapper`.

The event contains:

- `orderId`
- `customerId`
- `amount`

#### 4. Save the Inbox event

For a new event, an Inbox record is created with status `PENDING`.

This records that the event has been received.

#### 5. Perform the business operation

The service creates a payment record using the actual data received in the event.

For example:

```text
orderId: 6
customerId: CUST006
amount: 6200.00
status: CREATED
```

#### 6. Mark the event as processed

After successfully saving the payment, the Inbox event status is changed to `PROCESSED`.

#### 7. Commit the transaction

The Inbox record and payment record are saved within the same `@Transactional` method.

If payment creation fails, the transaction rolls back, including the Inbox record.

This is the key guarantee of the Inbox Pattern.

## Verifying the Flow

### 1. Watch Kafka messages

Open another PowerShell terminal and run:

```powershell
docker exec -it outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events `
  --from-beginning `
  --property print.key=true
```

After creating an order, a message similar to this should appear:

```text
1    {"orderId":1,"customerId":"CUST001","amount":1500.0}
```

The first value is the Kafka message key, which represents the Outbox event ID.

The second value is the JSON event payload.

### 2. Verify Outbox records

Connect to PostgreSQL:

```powershell
docker exec -it outbox-postgres psql -U postgres -d outboxdb
```

Run:

```sql
SELECT id, aggregate_id, event_type, status
FROM outbox_events
ORDER BY id;
```

Expected status after successful publication:

```text
PUBLISHED
```

### 3. Verify Inbox records

Run:

```sql
SELECT id, event_id, event_type, status, received_at, processed_at
FROM inbox_events
ORDER BY id;
```

Expected result:

```text
event_id | event_type  | status
---------+-------------+----------
1        | OrderCreated| PROCESSED
```

### 4. Verify payment records

Run:

```sql
SELECT id, order_id, customer_id, amount, status
FROM payments
ORDER BY id;
```

Example:

```text
id | order_id | customer_id | amount | status
---+----------+-------------+--------+---------
1  | 1        | CUST001     | 1500   | CREATED
```

The payment should contain the values received from the Kafka event payload.

## Testing Duplicate Event Handling

One important way to verify the Inbox Pattern is to manually send the same event ID to Kafka more than once.

### 1. Open a Kafka console producer

Run:

```powershell
docker exec -it outbox-kafka /opt/kafka/bin/kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events `
  --property parse.key=true `
  --property key.separator=:
```

### 2. Send an existing event again

For example, if event ID `6` has already been processed, enter:

```text
6:{"orderId":6,"customerId":"CUST006","amount":6200.00}
```

Press Enter.

### 3. Check the application console

You should see:

```text
Received event: 6
Duplicate event detected. Skipping: 6
```

### 4. Verify the payment table

Run:

```sql
SELECT id, order_id, customer_id, amount, status
FROM payments
WHERE order_id = '6';
```

Expected result:

```text
id | order_id | customer_id | amount | status
---+----------+-------------+--------+---------
1  | 6        | CUST006     | 6200   | CREATED
```

There should be only one payment record for that event.

This demonstrates how the Inbox Pattern prevents duplicate event delivery from repeating the business operation in the tested sequential scenario.

## Failure Scenarios and Delivery Semantics

### Transactional Outbox

**1. Database transaction fails**

If saving the order or Outbox event fails, the database transaction rolls back. Neither record is committed.

**2. Kafka is unavailable**

The order and Outbox event can still be committed.

The event remains `NEW` when publication fails and can be retried when Kafka becomes available.

**3. Kafka acknowledges, but the application crashes before the status update**

The event may remain `NEW` even though Kafka already received it.

A later publisher run may publish it again.

This means duplicate messages are possible.

### Transactional Inbox

**4. Kafka delivers the same event again**

The Inbox service checks the event ID.

If it already exists, the event is skipped and another payment is not created.

**5. Payment creation fails**

Because Inbox persistence and payment creation happen in the same database transaction, the transaction rolls back.

The event can be retried instead of leaving a committed Inbox record that incorrectly indicates successful processing.

**6. Consumer processes an event but fails before Kafka offset commitment**

Kafka may deliver the event again.

The Inbox record helps identify that the event has already been processed, preventing the business operation from being repeated.

### Delivery Guarantee

The combined Outbox and Inbox approach generally provides:

- At-least-once event delivery.
- Duplicate detection at the consumer.
- Idempotent business processing for the implemented operation.

It does **not** provide true end-to-end exactly-once delivery.

The important idea is:

**Messages may be delivered more than once, but the consumer should avoid repeating the same business effect.**

## Important Concepts

| Concept | Explanation |
|---|---|
| Dual-write problem | Risk of inconsistency when writing to a database and message broker independently |
| Transactional Outbox | Saves business data and its event in one database transaction |
| Outbox table | Durable storage for events awaiting publication |
| Publisher | Reads pending Outbox events and sends them to Kafka |
| Transactional Inbox | Records received event IDs to prevent duplicate processing |
| Inbox table | Stores received events and their processing status |
| Event ID | Unique identifier used to identify a particular event |
| Idempotency | Repeating an operation does not repeat its business effect |
| Atomicity | Related database operations commit or roll back together |
| Eventual consistency | Downstream services become consistent asynchronously |
| At-least-once delivery | A message may be delivered more than once |
| Exactly-once processing | A business effect is applied once, even if delivery is repeated |
| CDC | Change Data Capture; an alternative to polling that reads database changes from the transaction log |

## Current Scope and Limitations

This repository is a learning implementation focused on understanding the core Transactional Outbox and Inbox Patterns.

### Implemented

- Order creation REST API.
- Atomic persistence of order and Outbox event.
- Scheduled polling of unpublished events.
- Kafka event publishing.
- Outbox publication status update.
- Kafka event consumer.
- Unique event ID in the Kafka message key.
- Inbox event persistence.
- Duplicate event detection using event ID.
- Payment creation using event payload data.
- Atomic Inbox and payment database operations.
- Duplicate event testing.
- Local end-to-end verification.

### Not implemented as production-grade features

- Database row claiming or locking for multiple publisher instances.
- Durable retry policy with backoff and maximum attempts.
- Dead Letter Queue (DLQ).
- Fully concurrency-safe duplicate event handling.
- Inbox retention, cleanup or archival.
- Comprehensive automated integration and failure-recovery tests.
- Production secrets and deployment configuration.
- Separate databases and independently deployed Order and Payment services.

The in-process `AtomicBoolean` in the publisher only prevents overlapping runs within one application instance. It does not coordinate multiple application instances.

The current Inbox implementation checks for an existing event before inserting a new one. The unique database constraint protects event ID uniqueness, but concurrent duplicate deliveries can still race. This implementation is intended to demonstrate the core concept rather than provide complete production-grade concurrency handling.

## Possible Improvements

For a production-oriented extension, consider:

1. Add retry counters, retry scheduling and backoff.
2. Route repeatedly failing messages to a Dead Letter Topic.
3. Use PostgreSQL row claiming, such as `FOR UPDATE SKIP LOCKED`, to coordinate multiple publishers.
4. Improve concurrent duplicate handling using database constraints and appropriate transaction handling.
5. Add Inbox retention, cleanup and archival.
6. Consider Change Data Capture with Debezium for higher-throughput event publishing.
7. Add integration tests for database rollback, Kafka unavailability, duplicate delivery and application restarts.
8. Add structured logging, metrics and monitoring.
9. Configure database migrations and production-safe schema management.
10. Separate Order and Payment services into independently deployed microservices with their own databases.

---

## Key Takeaways

### Transactional Outbox Pattern

**Save the business data and its corresponding event in the same database transaction. Publish the event asynchronously from the Outbox table.**

This prevents an event from being lost when the business transaction commits but Kafka is temporarily unavailable.

### Transactional Inbox Pattern

**Record the event ID and perform the business operation in the same database transaction. Skip events that have already been processed.**

This prevents duplicate event delivery from causing duplicate business effects.

### Together

The Outbox Pattern helps ensure reliable event publication, while the Inbox Pattern helps ensure duplicate-safe event consumption.

Together, they are useful building blocks for reliable communication in event-driven microservices architectures.

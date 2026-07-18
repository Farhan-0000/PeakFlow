# PeakFlow - Interview Guide

This guide is designed to help you explain and defend the architectural decisions, trade-offs, and failure recoveries built into PeakFlow during a system design or backend engineering interview.

## 1. The 30-Second Elevator Pitch
"PeakFlow is an event-driven order processing engine built in Go. It's designed to solve the problem of dropping requests during massive traffic spikes. It decouples fast, synchronous HTTP order acceptance from slow, asynchronous business processing using PostgreSQL, a Transactional Outbox, and Kafka. In load testing, it successfully absorbed a 500-VU concurrent spike with 100% acceptance and zero dropped orders, relying on strict idempotency and at-least-once delivery semantics to guarantee correctness."

## 2. The 2-Minute Architecture Walkthrough
1. **Acceptance (Synchronous):** A client sends a `POST /orders` request with an `Idempotency-Key`. The Go API receives this. 
2. **Validation:** The API validates the order, querying a Redis cache-aside layer for product availability to avoid hitting the database.
3. **Persistence (The Outbox Pattern):** The API opens a single PostgreSQL transaction. It inserts the order into the `orders` table (enforcing idempotency via a unique constraint) and simultaneously inserts an `OrderCreated` event into an `outbox_events` table. 
4. **Publishing (Asynchronous):** A background goroutine polls the outbox using `FOR UPDATE SKIP LOCKED`, publishing the events to a Kafka topic and marking them published. 
5. **Processing (Asynchronous):** A separate Go Worker consumes events from Kafka with manual offset commits. It executes the slow business logic idempotently, handling retries, and routing fatal failures to a Dead Letter Queue (DLQ).

## 3. Why Kafka?
Kafka was chosen because it provides durable, replayable, and horizontally scalable event streaming. Unlike RabbitMQ which is purely push-based, Kafka's append-only log allows new consumer groups to replay history, and its partition-based architecture natively supports high-throughput concurrent processing.

## 4. Why Redis?
Redis acts as a read-through cache for product lookups during validation. During a traffic spike, querying the relational database for static product data thousands of times per second wastes DB connections and CPU. Redis absorbs this read-heavy load, protecting the primary database so it can focus on write-heavy transactional operations.

## 5. Why PostgreSQL?
PostgreSQL provides robust ACID guarantees. In a system dealing with money and inventory, we need strict consistency during order creation. Postgres allows us to atomically save the order and the outbox event together in a single transaction, preventing split-brain dual-write issues.

## 6. Why a Transactional Outbox?
Without an outbox, you face the "Dual-Write Problem". If you save the order to the DB and then publish to Kafka, a crash between those two steps means the order is saved but the event is lost forever. If you reverse the order, you risk publishing an event for an order that fails to save. The outbox guarantees that the event is *always* eventually published if and only if the order is successfully committed.

## 7. How API Idempotency Works
We rely on the database, not a distributed lock. The `orders` table has a `UNIQUE` constraint on `idempotency_key`. If multiple concurrent requests arrive with the same key, only the first one succeeds in inserting. The others hit a `23505 (unique_violation)` constraint error. We catch that error, fetch the original order, and return it to the client safely.

## 8. Why At-Least-Once Delivery? (Not Exactly-Once)
Exactly-once processing in distributed systems is notoriously difficult and often requires Kafka Transactions coupled with identical exactly-once downstream systems. Instead, we embrace **At-Least-Once** delivery. Kafka guarantees the message arrives at least once, and we engineer the *consumer* to be strictly idempotent, which achieves the exact same business outcome with vastly less infrastructure complexity.

## 9. How Duplicate Events are Handled
If the worker receives a duplicate event (e.g. the relay crashed after publishing but before marking it published in the DB), it checks the DB. If the order is already `PROCESSED` or `FAILED`, the worker safely ignores the event and commits the Kafka offset without re-running any business logic.

## 10. How Retries and the DLQ Work
The worker increments an `Attempt` counter inside the event payload. 
- If a transient error occurs and `Attempt <= 3`, the event is published to `orders.retry`.
- If a fatal error occurs or `Attempt > 3`, the event is published to `orders.dlq`, and the database state is marked `FAILED`. 
The source Kafka offset is *only* committed after a successful publish to these fallback topics.

## 11. What if Kafka is Unavailable?
If Kafka goes down, the API remains 100% operational. The Transactional Outbox continues accumulating events in PostgreSQL. When Kafka recovers, the Outbox Relay simply resumes publishing the backlog. 

## 12. What if Redis is Unavailable?
The system falls back to querying PostgreSQL directly. This degrades performance (latency increases and DB load spikes) but preserves strict availability and correctness.

## 13. What if a Worker Crashes?
Because the worker uses `kgo.DisableAutoCommit()`, the Kafka offset is not committed until processing finishes. If the worker crashes mid-flight, Kafka will eventually redeliver the event to another active worker in the consumer group.

## 14. How Stale PROCESSING Orders Recover
If a worker crashes mid-process, the order gets stuck in a `PROCESSING` state. When the event is redelivered, the new worker checks the order's `updated_at` timestamp. If it is older than the 30-second lease timeout, the new worker uses an atomic SQL update (`UPDATE ... WHERE status='PROCESSING' AND updated_at < NOW() - 30s`) to claim the order and safely execute the logic.

## 15. The Main Bottleneck Observed
During the k6 load testing, the primary bottleneck was database connection contention and CPU context-switching on the local machine (since Postgres, Kafka, Redis, API, and Worker were all sharing the same Docker host). P95 latency increased during burst loads, but throughput held steady, proving the async architecture successfully absorbs the back-pressure.

## 16. The Most Important Architectural Trade-Off
The 30-second stale processing timeout lease. We chose this over implementing a distributed locking service (like Redlock) to keep the system simple and robust. The trade-off is that if legitimate processing takes longer than 30 seconds, a second worker could incorrectly reclaim the order, leading to duplicate execution. This highlights why downstream business logic must also remain strictly idempotent.

## 17. What Would Change for Production Scale?
1. **Separate Outbox Poller:** Move the Outbox Relay out of the API process and into a standalone microservice to prevent API nodes from competing for DB locks.
2. **Postgres Logical Replication (CDC):** Replace the SQL `FOR UPDATE SKIP LOCKED` polling with Debezium reading the Postgres WAL (Write-Ahead Log) to stream outbox events directly into Kafka without polling overhead.
3. **Database Sharding/Read-Replicas:** Scale PostgreSQL horizontally for reads, and partition by user or region for writes.
4. **Delayed Kafka Topics:** Implement actual delay logic for the `orders.retry` topic using Kafka delay queues or a scheduling service, rather than immediate requeuing.

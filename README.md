# PeakFlow: Peak-Traffic Order Processing Engine

PeakFlow is an event-driven order processing engine designed to remain responsive under massive sudden traffic spikes. It decouples synchronous API order acceptance from heavy downstream asynchronous business processing using Go, Apache Kafka, Redis, and PostgreSQL.

This project serves as a concrete demonstration of distributed systems engineering concepts, including cache-aside patterns, idempotency constraints, the Transactional Outbox pattern, and Dead Letter Queues.

---

## 1. Problem Being Solved

In high-throughput e-commerce and food delivery systems (like Amazon, Zomato, or DoorDash), sudden traffic spikes (e.g., Flash Sales, Superbowl halftime) can overwhelm downstream business logic (payment gateways, inventory reservation, restaurant dispatch). 

If the entire order processing lifecycle is synchronous (blocking the HTTP request until completion), the system will quickly exhaust database connections and memory, leading to cascading failures, timeouts, and dropped orders.

**The Solution:** Asynchronous decoupling.
The API should do the bare minimum required to safely persist the intent of the order, guarantee exactly-once acceptance (idempotency), and return `201 Created` immediately. A background worker then processes the order asynchronously at its own maximum sustainable pace, preventing systemic overload.

---

## 2. Architecture

```mermaid
graph TD
    Client[Client/Mobile App] -->|POST /orders| API[Go API Server]
    API <-->|1. Check/Set| Redis[(Redis Cache)]
    API <-->|2. Transaction: Insert Order + Outbox Event| DB[(PostgreSQL)]
    
    API -.->|3. Poll Outbox Relay| DB
    API -->|4. Publish Event| Kafka["Kafka (orders.created)"]
    
    Kafka -->|5. Consume Event| Worker[Go Worker Service]
    Worker <-->|6. Update Status| DB
    
    Worker -.->|Failure < 3 attempts| RetryTopic["Kafka (orders.retry)"]
    Worker -.->|Failure >= 3 attempts| DLQTopic["Kafka (orders.dlq)"]
```

---

## 3. Request Lifecycle

1. **Client Request:** The client submits a `POST /orders` request with a unique `Idempotency-Key` header.
2. **Product Validation (Cache-Aside):** The API checks Redis for product existence/availability. If missed, it queries PostgreSQL and updates Redis.
3. **Idempotent Persistence:** The API wraps the order creation and an `OrderCreated` event into a single atomic PostgreSQL transaction. The `Idempotency-Key` has a `UNIQUE` constraint in the database to prevent concurrent duplicate orders.
4. **Fast Response:** The API returns `201 Created` to the client.
5. **Outbox Relay:** A background goroutine in the API polls the `outbox_events` table and publishes unpublished events to the `orders.created` Kafka topic.
6. **Asynchronous Processing:** The dedicated Worker service consumes the event, simulates complex downstream business logic, and updates the order status to `PROCESSED`.
7. **Failure Handling:** If the worker encounters a transient error, it routes the event to `orders.retry`. If it exceeds maximum retries, the event is routed to `orders.dlq` and the order is marked `FAILED`.

---

## 4. Tech Stack

- **Language:** Go 1.26
- **Database:** PostgreSQL 15 (Primary datastore, Idempotency constraints, Outbox table)
- **Cache:** Redis 7 (Cache-aside for product lookups)
- **Message Broker:** Apache Kafka 7.4 (KRaft mode, Event streaming, Retries, DLQ)
- **Kafka Client:** `franz-go` (Pure Go Kafka client)
- **Migrations:** `golang-migrate`
- **Load Testing:** `k6`
- **Deployment:** Docker & Docker Compose

---

## 5. Key Engineering Decisions & System Semantics

### The Dual-Write Problem & Transactional Outbox
Writing to a database and publishing to Kafka sequentially within an API request creates the "Dual-Write Problem". If the database commits but the Kafka publish fails (due to a crash or network error), the system enters an inconsistent state. 
**Decision:** We implemented the **Transactional Outbox pattern**. The order and the Kafka event are written to PostgreSQL in the *same transaction*. A background relay then guarantees at-least-once delivery to Kafka.

### Idempotency Design
To prevent users from accidentally being charged twice during network retries, order creation requires an `Idempotency-Key`.
**Decision:** We rely on PostgreSQL's ACID guarantees. A `UNIQUE` constraint on the `idempotency_key` column guarantees that even if 50 concurrent requests arrive simultaneously, only exactly 1 order is created. (Demonstrated in Load Test Scenario 3).

### Event Processing Semantics (At-Least-Once)
Kafka does *not* automatically provide exactly-once application semantics, and this system does *not* attempt to claim exactly-once processing. Instead, it implements robust **at-least-once delivery** through the following mechanisms:
1. **Manual Offset Management:** The worker disables Auto-Commit (`kgo.DisableAutoCommit()`). A Kafka source offset is only explicitly committed *after* the business logic successfully finishes, OR after the event is successfully acknowledged by Kafka's Retry/DLQ topics.
2. **Idempotent Handling of Duplicates:** If the worker crashes or the Outbox Relay sends a duplicate event, the worker checks the database state. If the order is already in a terminal state (`PROCESSED` or `FAILED`), the duplicate is safely ignored and its offset is committed without re-running any business logic.
3. **Stale Processing Recovery:** If a worker hard-crashes mid-processing, the order is left in an ambiguous `PROCESSING` state in the database. When the message is re-delivered, the system evaluates the order's `updated_at` timestamp. 
   - If the timestamp is fresh (under 30s), the system assumes another worker is still actively processing it, returns a retryable error, and intentionally does not commit the offset.
   - If the timestamp is stale (older than 30s), the system assumes the previous worker crashed. It executes an atomic conditional SQL update to refresh the `updated_at` timestamp and claim the order. Only the worker that successfully refreshes the timestamp executes the business logic.
   *Trade-off:* This lightweight timeout lease avoids the complexity of distributed locking (e.g. Redis locks or Zookeeper). However, it does mean that if legitimate processing takes longer than 30s, a second worker could incorrectly reclaim the order, leading to duplicate execution. Downstream business logic must be kept idempotent to tolerate this edge case safely.

### Why Redis? And What if it Fails?
Redis is used as a read-through cache for the `GET /products/:id` lookup during order validation to protect the database from heavy read spikes. 
**Fallback:** If Redis is unavailable, the system degrades gracefully. Cache errors are logged, and requests fall back directly to PostgreSQL. The system remains operational, albeit at a lower max throughput.

### What if Kafka is Unavailable?
If Kafka crashes, the API continues accepting orders unhindered. The Outbox events accumulate safely in PostgreSQL. Once Kafka recovers, the Outbox Relay seamlessly resumes publishing the backlog.

### What if the Worker Crashes?
If the worker crashes mid-processing, Kafka's consumer group offset is not committed. When the worker restarts (or another worker scales up), the event is re-consumed, ensuring no dropped orders.

---

## 6. Database Schema Overview

- `products`: ID, name, price, available.
- `orders`: ID, status, total_amount, idempotency_key.
- `order_items`: Maps products to orders with quantities.
- `outbox_events`: aggregate_id, event_type, payload, published_at. 

---

## 7. Local Setup & Execution

### Prerequisites
- Git
- Docker & Docker Compose
- `make` (optional, for running convenience commands)

### 1. Clone the Repository
```bash
git clone https://github.com/Farhan-0000/PeakFlow.git
cd PeakFlow
```

### 2. Configure Environment Variables
Copy the example environment file:
```bash
cp .env.example .env
```
*(The default values in `.env.example` are pre-configured to work perfectly with the local Docker Compose setup).*

### 3. Start Infrastructure and Services
This starts the Go API, Go Worker, PostgreSQL, Redis, and Kafka in the background.
```bash
docker compose up -d --build
```

### 4. Wait for Services and Apply Migrations
Ensure the database is ready, then run the database schema migrations.
```bash
# This creates the schema, the outbox, and seeds the test products
docker compose exec api migrate -path /app/migrations -database "postgres://postgres:postgres@db:5432/peakflow?sslmode=disable" up
```

### 5. Verify Health (Optional)
Check that the API is up and running.
```bash
curl -i http://localhost:8080/health
```

---

## 8. API Examples

**Create an Order**
```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: efe3e8fb-a877-4405-b0ff-916c879b76bd" \
  -d '{
    "items": [
      { "product_id": "00000000-0000-0000-0000-000000000001", "quantity": 2 }
    ]
  }'
```

**View Order Status**
```bash
curl http://localhost:8080/orders/{order_id}
```

---

## 9. Failure Demonstration

The system is pre-seeded with specific `product_id`s that trigger failure behaviors in the worker to demonstrate the Retry/DLQ architecture:

- **Transient Failure:** Creating an order with Product ID ending in `...0002` causes the worker to fail processing the first time. It routes the event to `orders.retry`, which is re-consumed, and succeeds on the second attempt.
- **Fatal Failure (DLQ):** Creating an order with Product ID ending in `...0003` causes permanent failure. After 3 retries, the event is routed to `orders.dlq` and the order status is updated to `FAILED`.

---

## 10. Load Testing & Benchmarks

The project includes an automated `k6` benchmark suite executed via Docker.

### Running Benchmarks
```bash
# 1. Standard Sustained Load
make load-test

# 2. Traffic Spike (500 VUs)
make spike-test

# 3. Idempotency Concurrency Test
make idempotency-test
make verify-idempotency
```

### Verified Benchmark Results (Local Docker Environment)
- **Sustained Throughput:** ~3,630 HTTP requests/sec.
- **Spike Resilience:** Maintained 100% acceptance and 0% error rate during a rapid 500-VU surge.
- **Latency:** ~17.57ms p95 latency under standard load.
- **Idempotency Correctness:** 50 concurrent requests sharing a single Idempotency-Key resulted in exactly 1 logical database record.

For detailed numbers and hardware specifications, see [BENCHMARKS.md](docs/BENCHMARKS.md).

---

## 11. Trade-offs & Known Limitations

- **Outbox Polling Latency:** The API polls the outbox table every 500ms. In a massive production system, a CDC (Change Data Capture) tool like Debezium reading the Postgres WAL would be more scalable than application-level polling.
- **Synchronous Kafka Publish in Relay:** The outbox relay produces to Kafka synchronously to simplify error handling in this MVP. High-throughput relays typically use asynchronous callbacks.
- **Single Worker Process:** The architecture is designed to scale horizontally via Kafka consumer groups, but the Docker Compose setup currently runs a single worker instance.

---

## 12. Future Improvements
- Implement Debezium for CDC-based outbox publishing.
- Add Prometheus/Grafana metrics for deep observability.
- Introduce distributed tracing (OpenTelemetry) across the API and Worker boundaries.

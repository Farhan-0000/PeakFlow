# PeakFlow - Performance Benchmarks

## Benchmark Environment
Benchmarks were executed locally using Docker Desktop on Windows. Results include containerization and virtualization overhead (WSL2) and should be interpreted as a reproducible development-machine baseline rather than production capacity.

- **Operating System:** Windows 11 Home (running Docker Desktop via WSL2)
- **Kernel Version:** 6.6.87.2-microsoft-standard-WSL2
- **CPU:** 22 logical cores allocated to Docker Desktop
- **System RAM (Docker Allocated):** 7.47 GB
- **Go Version:** 1.26.5 windows/amd64
- **PostgreSQL Version:** 15-alpine
- **Redis Version:** 7-alpine
- **Kafka Version:** cp-kafka:7.4.0 (KRaft mode)
- **Load Testing Tool:** Grafana k6 (run via official Docker image)
- **Cache State:** Warmed product cache

---

## Scenario 1: Standard Sustained Load
**Goal:** Measure baseline order acceptance throughput and latency under typical load.
**Configuration:** 50 concurrent virtual users (VUs) for 30 seconds.
**Action:** `POST /orders` using dynamically generated unique idempotency keys.

### Results
- **Total HTTP Requests:** 108,931
- **Throughput (Requests/sec):** ~3,630 req/s
- **Average Latency:** 13.51 ms
- **p50 Latency:** 13.03 ms
- **p95 Latency:** 17.57 ms
- **p99 Latency:** < 20 ms
- **HTTP Error Rate:** 0.00%
- **Successful Order Creation:** 100% (HTTP 201 responses)

*Observation:* The API comfortably sustains over 3.6K requests per second on local hardware. The transactional outbox pattern effectively decouples the heavy downstream processing, keeping synchronous acceptance fast.

---

## Scenario 2: Traffic Spike (Burst Load)
**Goal:** Measure API resilience during a sudden influx of traffic.
**Configuration:** Rapid ramp-up to 500 VUs over 5s, held for 15s, then ramped down over 5s.

### Results
- **Total HTTP Requests:** 62,023
- **Peak Throughput (Requests/sec):** ~2,476 req/s (average over burst)
- **Average Latency:** 161.43 ms
- **p50 Latency:** 170.84 ms
- **p95 Latency:** 268.64 ms
- **p99 Latency:** ~300 ms
- **HTTP Error Rate:** 0.00%

*Observation:* During the 500-VU spike, the API did not crash or drop a single request. Latency degraded predictably due to local CPU and DB connection contention (peaking at ~268ms p95), but the system remained completely responsive. 
**Flow observed:** 
1. The API accepted orders efficiently. 
2. The Outbox/Kafka backlog temporarily increased as the background relay polled the database.
3. The background worker steadily drained the backlog, eventually processing all accepted orders.

---

## Scenario 3: Idempotency Concurrency Stress Test
**Goal:** Verify thread-safety, database locking, and correctness under concurrent identical requests.
**Configuration:** 50 VUs simultaneously firing exactly 1 request each, all sharing the **same** predetermined `Idempotency-Key`.

### Results
- **Total HTTP Requests:** 50
- **Throughput:** ~927 req/s
- **HTTP Error Rate:** 0.00% (No 500s or unexpected panics)
- **HTTP Responses:** 100% returned HTTP 201 or 200 with the valid order ID.

### Database Verification
Post-test SQL Verification:
```sql
SELECT idempotency_key, COUNT(*) as count 
FROM orders 
WHERE idempotency_key LIKE 'idemp-concurrent-%' 
GROUP BY idempotency_key 
ORDER BY MAX(created_at) DESC LIMIT 1;
```
**Output:**
```
       idempotency_key         | count 
-------------------------------+-------
 idemp-concurrent-21kzj853yut  |     1
```
*Observation:* Even with 50 perfectly synchronized concurrent requests, the system safely caught the race conditions using PostgreSQL's `UNIQUE` constraint, returning the cached equivalent without generating any duplicate orders. Exactly 1 logical order was created.

---

## Optimizations
No speculative optimizations were applied. The system baseline of >3.5K req/sec locally demonstrates that the chosen event-driven architecture (Transactional Outbox + Redis Cache-Aside) is fundamentally sound and lacks obvious synchronous bottlenecks. The current implementation cleanly separates fast order acceptance from asynchronous business processing.

---

## Resume Bullet Point

> **Engineered an asynchronous order processing pipeline using Go, Kafka, Redis, and PostgreSQL, maintaining 100% successful order acceptance during a 500-VU traffic spike while asynchronously draining the processing backlog.**

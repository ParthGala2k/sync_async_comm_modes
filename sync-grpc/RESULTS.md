# Part A — Synchronous gRPC: Results & Observations

## System Under Test

```
Test client (host)
    │  gRPC :50051
    ▼
order_service  →(gRPC)→  inventory_service  →(gRPC)→  notification_service
```

**Language:** Go 1.24 | **Transport:** gRPC over HTTP/2 | **Serialisation:** Protobuf

---

## Results

### Scenario 1 — Baseline

`SLOW_MODE=false  FAIL_MODE=false  INVENTORY_TIMEOUT_SEC=10`

| Metric   | Value  |
|----------|--------|
| Requests | 30     |
| Errors   | 0      |
| Min      | 6ms    |
| P50      | 8ms    |
| P95      | 49ms   |
| P99      | 52ms   |
| Max      | 377ms  |

Total test time: **0.70s**

---

### Scenario 2 — Slow Inventory (2s artificial delay)

`SLOW_MODE=true   FAIL_MODE=false  INVENTORY_TIMEOUT_SEC=10`

| Metric   | Value   |
|----------|---------|
| Requests | 30      |
| Errors   | 0       |
| Min      | 2.007s  |
| P50      | 2.009s  |
| P95      | 2.013s  |
| P99      | 2.013s  |
| Max      | 2.175s  |

Total test time: **60.46s**

---

### Scenario 3 — Inventory Failure (gRPC `Unavailable`)

`SLOW_MODE=false  FAIL_MODE=true   INVENTORY_TIMEOUT_SEC=10`

| Metric   | Value  |
|----------|--------|
| Requests | 30     |
| Errors   | 30     |
| Min      | 5ms    |
| P50      | 7ms    |
| P95      | 49ms   |
| P99      | 50ms   |
| Max      | 127ms  |

Total test time: **0.59s**

---

### Scenario 4 — Enforced Deadline (slow inventory + 1s timeout)

`SLOW_MODE=true   FAIL_MODE=false  INVENTORY_TIMEOUT_SEC=1`

| Metric   | Value   |
|----------|---------|
| Requests | 30      |
| Errors   | 30      |
| Min      | 1.004s  |
| P50      | 1.005s  |
| P95      | 1.009s  |
| P99      | 1.012s  |
| Max      | 1.137s  |

Total test time: **30.30s**

---

## Analysis

### Scenario 1 — Why P95 (49ms) is 6× higher than P50 (8ms)

gRPC runs over HTTP/2, which requires a TCP + HTTP/2 SETTINGS handshake on first
use. The first 1–2 requests pay ~40ms for that. After the connection is established
it is reused for all subsequent requests (persistent connection), dropping latency
to ~8ms. In production, connection pools keep connections warm so cold-start
spikes don't appear.

### Scenario 2 — Why the test took exactly 60 seconds

```
30 requests × 2s per request = 60s
```

The test loop is sequential — one request at a time. With `SLOW_MODE=true`,
every goroutine inside order_service that handles a request is parked for 2s
waiting on the inventory RPC. The student's request is blocked for the full 2s.

In a real system with concurrent users this compounds: 100 students submitting
orders simultaneously means 100 goroutines all blocked waiting on inventory,
consuming memory and connections. The system appears "up" but is effectively
stalled. This is the core cost of synchronous composition.

### Scenario 3 — Why fast failure is the "good" case

All 30 requests failed but each took only 5-7ms — nearly identical to the
successful baseline. The `codes.Unavailable` error from inventory propagated
immediately through order_service to the test client. No hanging, no waiting.

The student learns their order failed right away and can retry or go somewhere
else. Compare to Scenario 2 where a slow (not failed) inventory makes the
student wait 2s for a result that may succeed or fail.

**Lesson:** A service that fails fast is easier to build resilience around than
one that fails slowly.

### Scenario 4 — What a deadline actually does

order_service set a 1s `context.WithTimeout` on the inventory call. Inventory
slept 2s. At exactly 1s, Go's context machinery cancelled the in-flight RPC
and returned `codes.DeadlineExceeded` to order_service. The student got an
error at 1s instead of waiting 2s.

Total test time was 30s (30 × 1s cutoff) vs 60s in Scenario 2 — exactly half.
Deadlines protect the caller from being held hostage by a slow downstream.
Without them, a single slow dependency can exhaust the caller's goroutine pool.

---

## Summary Table

| Scenario          | P50      | Errors | Test time | Key takeaway                          |
|-------------------|----------|--------|-----------|---------------------------------------|
| 1 — Baseline      | 8ms      | 0/30   | 0.7s      | gRPC is fast when everything is healthy |
| 2 — Slow (2s)     | 2.009s   | 0/30   | 60.5s     | Caller latency = downstream latency   |
| 3 — Fail (fast)   | 7ms      | 30/30  | 0.6s      | Fast failure ≈ baseline speed         |
| 4 — Timeout (1s)  | 1.005s   | 30/30  | 30.3s     | Deadlines cap worst-case wait time    |

---

## What Changes in Part B (RabbitMQ)

| Property              | Part A — gRPC sync              | Part B — RabbitMQ async            |
|-----------------------|---------------------------------|------------------------------------|
| Order response time   | inventory_time + notif_time     | ~milliseconds (publish to queue)   |
| Inventory goes down   | Student gets immediate error    | Orders queue up, drain on restart  |
| Notification is slow  | Student waits for it            | Student never waits for it         |
| Inventory is slow     | Every student waits             | No student is affected             |
| Coupling              | All services must be up         | Only the broker must be up         |

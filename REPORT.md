# CMPE 273 — Communication Modes Lab: Final Report

**Course:** CMPE 273 — Enterprise Distributed Systems  
**System:** Campus food ordering (student → order → inventory → notification)  
**Language:** Go 1.24 | **Tooling:** gRPC, RabbitMQ, Kafka, Docker

---

## Overview

This lab implements the same campus food ordering system three ways, each representing a distinct communication paradigm:

| Part | Technology | Style | When the caller gets a response |
|---|---|---|---|
| A | gRPC | Synchronous RPC | After every downstream service finishes |
| B | RabbitMQ | Async messaging | Immediately — result delivered later |
| C | Kafka | Event streaming | Immediately — consumers process independently |

The same `common/` module (shared proto definitions, domain models, ID generators) was reused across all three parts via a Go workspace (`go.work`).

---

## Part A — Synchronous gRPC

### Architecture

```
student → order_service (:50051)
              │  gRPC
              ▼
         inventory_service (:50052)
              │  gRPC
              ▼
         notification_service (:50053)
              │
              ▼
         response back to student
```

Every hop is blocking. The student waits for the entire chain.

### Test Results

**Scenario 1 — Baseline (no faults)**

| P50 | P95 | P99 | Max | Errors | Total time |
|---|---|---|---|---|---|
| 8ms | 49ms | 52ms | 377ms | 0/30 | 0.7s |

P95 was 6× P50 because the first request paid the TCP + HTTP/2 handshake cost (~40ms). After connection reuse kicked in, latency dropped to ~8ms. In production, connection pools eliminate this spike.

**Scenario 2 — Slow Inventory (2s artificial delay)**

| P50 | Errors | Total time |
|---|---|---|
| 2.009s | 0/30 | 60.5s |

With 30 sequential requests and a 2s inventory delay: `30 × 2s = 60s` exactly. Every student's request was parked for the full duration of the downstream call. The caller's latency is always ≥ the slowest downstream service.

**Scenario 3 — Inventory Failure (gRPC `Unavailable`)**

| P50 | Errors | Total time |
|---|---|---|
| 7ms | 30/30 | 0.6s |

All requests failed, but each failed in ~7ms — nearly the same speed as the healthy baseline. `codes.Unavailable` propagated immediately. Fast failure is easy to build resilience around; slow failure is not.

**Scenario 4 — Enforced Deadline (1s timeout, 2s inventory)**

| P50 | Errors | Total time |
|---|---|---|
| 1.005s | 30/30 | 30.3s |

`context.WithTimeout` cancelled each in-flight RPC at exactly 1s, returning `codes.DeadlineExceeded`. Total time was 30s — exactly half of Scenario 2's 60s. Deadlines prevent one slow downstream from holding a caller hostage indefinitely.

### Key Lessons — Part A

- **Latency cascades.** In a synchronous chain, the caller's response time equals the sum of all downstream latencies.
- **Fail fast > fail slow.** A service that returns an error immediately is easier to handle than one that hangs.
- **Deadlines are mandatory, not optional.** Without `context.WithTimeout`, a slow inventory would block all goroutines in order_service until the connection timed out at the OS level (minutes).
- **gRPC is transport-efficient.** HTTP/2 multiplexing, persistent connections, and Protobuf binary encoding make it much faster than REST+JSON for service-to-service calls.

---

## Part B — Async Messaging with RabbitMQ

### Architecture

```
student → order_service → [food.events exchange]
                                   │
                       ┌───────────┘
                       ▼
              q.order.placed
                       │
              inventory_service
                       │
              ┌────────┴────────┐
              ▼                 ▼
    q.inventory.reserved   q.inventory.failed
              │
    notification_service
```

`order_service` publishes and returns `"pending"` in milliseconds. The rest of the pipeline runs asynchronously.

Dead letters: messages that cannot be parsed are `nack`'d (no requeue) and routed automatically to `q.dead.letters` via the dead-letter exchange.

### Test Results

**Test 1 — Backlog Drain**

`inventory_service` was stopped. 10 orders were published — all returned `"pending"` immediately. The `q.order.placed` queue depth climbed to 10. When inventory restarted it drained the entire backlog automatically. No orders were lost. No errors reached the student.

In Part A, all 10 requests would have returned errors or hung until timeout.

**Test 2 — Idempotency**

```
stock before: pizza-slice = 1000
published delivery #1 (EventID=TEST-IDEM-1776605965385684500)
published delivery #2 (EventID=TEST-IDEM-1776605965385684500)
stock after:  pizza-slice = 998   ✓ (dropped by exactly 2, not 4)
```

RabbitMQ guarantees at-least-once delivery. If a consumer crashes after processing but before acknowledging, the message is redelivered. `inventory_service` tracks processed EventIDs in a `sync.Map`. On the second delivery it recognises the ID, acks, and skips — stock moves by exactly the right amount.

**Test 3 — Dead Letter Queue**

```
published malformed message to order.placed
waiting for inventory_service to reject it → DLQ ...
✓ DLQ received rejected message (length=46 bytes)
body: {"event_type": "order.placed", "broken_json":
```

The broken message did not block or loop. It was isolated to `q.dead.letters` so the rest of the queue continued processing normally.

### Key Lessons — Part B

- **Temporal decoupling.** Publisher and consumer do not need to be alive at the same time. Inventory can be down for minutes; orders simply wait in the queue.
- **At-least-once delivery requires idempotency.** The broker will redeliver messages. Without an idempotency key check, side effects (stock decrements, charges) happen more than once.
- **DLQ as a safety valve.** Poison messages are isolated automatically rather than blocking or crashing the consumer.
- **Fan-out vs competing consumers.** Multiple queues bound to the same exchange key each get their own copy (fan-out). Multiple consumers on the same queue compete for messages (load balancing). They are different patterns requiring different topologies.
- **The cost of async.** The student no longer knows the final result synchronously. The system must provide some other mechanism (polling, push notification, email) to close the loop. This is a real product design trade-off.

---

## Part C — Streaming with Kafka

### Architecture

```
producer_order  →  topic: order-events
                         ↓
              inventory_consumer  →  topic: inventory-events
                                             ↓
                              analytics_consumer (reads both topics)
                                             ↓
                                       metrics.jsonl
```

Unlike RabbitMQ queues (messages deleted after ack), Kafka topics are an append-only log. Every message is retained and replayable.

### Test Results

**Test 1 — Consumer Lag Under Throttling**

`inventory_consumer` was slowed with `THROTTLE_MS=100` (100ms sleep per message) while the producer continued publishing. The Consumer Groups view in Kafka UI showed the lag column growing as the consumer fell further behind.

Kafka absorbed the backpressure without any message loss. The producer never slowed down or errored. The consumer simply fell behind and catches up when the throttle is removed. The gap between the latest offset and the consumer's committed offset is the lag — measurable, observable, and recoverable.

**Test 2 — Replay**

| Metric | Original run | Replay |
|---|---|---|
| total_orders | 819 | 819 |
| total_reserved | 0 | 818 |
| failure_rate | 0.0000 | 0.0000 |

The original `analytics_consumer` missed all inventory events — it started while `inventory_consumer` was still throttled and processing its backlog, so the inventory-events topic was largely empty when analytics first joined.

The replay used a fresh consumer group with `StartOffset=FirstOffset`, re-reading every event from offset 0. It captured all 818 reservations that the original run missed.

**The key lesson:** the data never left Kafka. A consumer that ran at the wrong time, with bad logic, or with a bug can always be fixed and re-run against the original stream. In RabbitMQ, those missed events would be permanently gone once consumed.

### Key Lessons — Part C

- **The log is the source of truth.** Kafka stores every event regardless of whether a consumer was ready. This enables audit trails, reprocessing, and debugging by replaying history.
- **Consumer groups are independent views.** Each group tracks its own offset. Adding a new consumer group (e.g., a new analytics job) does not affect existing consumers and can start from any point in history.
- **Consumer lag is a first-class metric.** Lag is the distance between the producer's latest offset and the consumer's committed offset. It is observable, alertable, and self-healing — the consumer catches up when it is no longer throttled.
- **Message keys control ordering.** Publishing with `key=OrderID` guarantees all events for a given order land on the same partition and are consumed in order. Without a key, related events can arrive out of order across partitions.
- **Replay is a superpower.** The ability to re-read a stream from offset 0 makes it possible to: backfill a new consumer with historical data, recover from a buggy consumer without data loss, and run A/B versions of processing logic against the same events.

---

## Cross-Cutting Comparison

### When does the caller get a response?

| Part | Caller waits for... |
|---|---|
| A — gRPC | All downstream services to finish |
| B — RabbitMQ | Message to be published (~1ms) |
| C — Kafka | Message to be written to log (~1ms) |

### What happens when inventory goes down?

| Part | Outcome |
|---|---|
| A — gRPC | Student gets an error immediately |
| B — RabbitMQ | Orders queue up; drain automatically on restart |
| C — Kafka | Producer writes to log; consumer catches up on restart |

### Can you recover missed events?

| Part | Answer |
|---|---|
| A — gRPC | No — the call either succeeded or failed |
| B — RabbitMQ | No — once consumed and acked, the message is gone |
| C — Kafka | Yes — reset to any offset and re-read |

### How do multiple consumers share work?

| Part | Model |
|---|---|
| A — gRPC | Direct call to one instance (load balancer picks) |
| B — RabbitMQ | Competing consumers on same queue (round-robin) OR fan-out via separate queues |
| C — Kafka | Each consumer group gets its own independent copy; within a group, partitions are divided among instances |

### Full trade-off matrix

| Property | Part A — gRPC | Part B — RabbitMQ | Part C — Kafka |
|---|---|---|---|
| Response latency | Downstream-bounded | Milliseconds | Milliseconds |
| Temporal coupling | Tight (all services must be up) | Loose (broker must be up) | Loose (broker must be up) |
| Ordering guarantee | Implicit (sequential chain) | Per-queue FIFO | Per-partition (key-based) |
| Message retention | None (ephemeral RPC) | Until acked | Configured retention period |
| Replay / audit | Not possible | Not possible | Native — reset offset |
| Duplicate handling | Not needed (at-most-once) | Required (at-least-once) | Required (at-least-once) |
| Observability | gRPC status codes | Queue depth, ack rate | Consumer lag, offset |
| Best for | Query/response, strong consistency | Task queues, job workers | Event streams, audit logs |

---

## Infrastructure Lessons

### Go Workspaces

A `go.work` file lets multiple local modules reference each other without publishing to a registry. Each Dockerfile overwrites `go.work` to include only the two modules it needs (`common` + the relevant part), so the Docker build does not try to pull modules that aren't copied into the image.

### Docker Multi-Stage Builds

All services use a two-stage Dockerfile: a `builder` stage that runs `go build` and a minimal `gcr.io/distroless/base-debian12` final image. The final image has no shell, no package manager, and no compiler — only the binary. This shrinks the attack surface and image size.

### Kafka KRaft Mode

Kafka 3.x+ can run without ZooKeeper using KRaft (Kafka Raft). The single-node setup uses `KAFKA_PROCESS_ROLES: broker,controller`. The healthcheck uses the bundled `kafka-topics.sh` script with `start_period: 30s` to allow Kafka time to initialize before Docker begins counting healthcheck failures.

---

## Summary

The three parts are not alternatives to compare on a score sheet. They are different tools for different problems:

- Use **gRPC** when the caller needs an immediate, authoritative answer and all services are expected to be available (inventory check before confirming a seat, authentication).
- Use **RabbitMQ** when work can happen after the caller has already moved on and you need job-queue semantics: competing workers, retries, DLQ isolation (sending confirmation emails, processing payments).
- Use **Kafka** when the event stream itself is the system of record: you need replay, audit, multiple independent consumers reading the same data at their own pace, or the ability to onboard new consumers without losing history.

In practice, most distributed systems use all three patterns simultaneously — a synchronous API for reads, a message queue for background jobs, and an event log for integration between domains.

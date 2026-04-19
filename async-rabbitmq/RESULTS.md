# Part B — Async Messaging with RabbitMQ: Results

## What changed from Part A

In Part A, `order_service` called `inventory_service` directly over gRPC. If inventory was slow or down, the student waited or got an error. Here, `order_service` publishes a message to RabbitMQ and returns `"pending"` immediately — the student never waits for inventory.

```
Part A:  student → order → inventory (blocks) → notification (blocks) → response
Part B:  student → order → "pending"   (milliseconds)
                    ↓
               [RabbitMQ queue]
                    ↓  (whenever inventory is ready)
             inventory → notification
```

---

## Test 1 — Backlog Drain (inventory down for 60s)

`inventory_service` was stopped. 10 orders were published via `POST /order`. All returned `"pending"` immediately — `order_service` had no idea inventory was down.

![Queue filling up and draining](screenshots/service_down_queue_filled.png)

**What the screenshot shows:** `q.order.placed` depth climbing to 10 while inventory is stopped, then dropping back to 0 the moment inventory restarts and drains the backlog. No orders were lost. No errors reached the student.

In Part A, all 10 requests would have returned errors or hung until timeout.

---

## Test 2 — Idempotency

```
=== RUN   TestIdempotency
    stock before: pizza-slice = 1000
    published delivery #1 (EventID=TEST-IDEM-1776605965385684500)
    published delivery #2 (EventID=TEST-IDEM-1776605965385684500)
    stock after: pizza-slice = 998 (expected 998)
    ✓ idempotency OK: stock dropped by exactly 2 despite two deliveries
--- PASS: TestIdempotency (3.19s)
```

RabbitMQ guarantees **at-least-once delivery** — if a consumer crashes after processing but before acknowledging, the message is redelivered. Without idempotency handling, stock would have dropped by 4.

`inventory_service` tracks processed `EventID`s in memory. On the second delivery it recognises the ID, acks the message, and skips processing. Stock moves by exactly the right amount.

---

## Test 3 — Dead Letter Queue (poison message handling)

```
=== RUN   TestDLQ
    published malformed message to order.placed
    waiting for inventory_service to reject it → DLQ ...
    ✓ DLQ received rejected message (length=46 bytes)
    body: {"event_type": "order.placed", "broken_json":
--- PASS: TestDLQ (3.19s)
```

A malformed message that cannot be parsed is `nack`'d without requeue. RabbitMQ automatically routes it to `q.dead.letters` via the dead-letter exchange. The broken message does not block or loop — it is isolated so the rest of the queue continues processing normally.

---

## Key Takeaways

| Property | Part A (gRPC) | Part B (RabbitMQ) |
|---|---|---|
| Response time | Inventory + notification time | Milliseconds always |
| Inventory goes down | Student gets an error | Orders queue up silently |
| Inventory comes back | Manual retry required | Backlog drains automatically |
| Duplicate delivery | Would double-charge | Idempotency key prevents it |
| Malformed message | Would crash or loop | Isolated to DLQ |

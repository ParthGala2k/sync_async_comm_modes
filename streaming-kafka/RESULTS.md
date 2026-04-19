# Part C — Streaming with Kafka: Results

## Architecture

```
producer_order  →  topic: order-events
                         ↓
              inventory_consumer  →  topic: inventory-events
                                             ↓
                              analytics_consumer (reads both topics)
                                             ↓
                                       metrics.jsonl
```

---

## Test 1 — Consumer Lag Under Throttling

`inventory_consumer` was slowed with `THROTTLE_MS=100` (100ms sleep per message) while the producer continued publishing. In Kafka UI → Consumer Groups → `inventory-consumer-group`, the lag column visibly grew as the consumer fell behind the stream.

**What this shows:** Kafka absorbs backpressure without any message loss. The producer never slows down or errors. The consumer simply falls behind and catches up when throttle is removed — the gap between the latest offset and the consumer's committed offset is the lag. This is measurable, observable, and recoverable.

---

## Test 2 — Replay

**Before replay (original run):**
```json
{"elapsed_minutes":"19.83","failure_rate":"0.0000","orders_per_min":"41.29",
 "total_failed":0,"total_orders":819,"total_reserved":0}
```

**After replay (fresh consumer group, offset reset to 0):**
```json
{"total_failed":0,"total_orders":819,"total_reserved":818}
```

| Metric | Original Run | Replay |
|---|---|---|
| total_orders | 819 | 819 |
| total_reserved | 0 | 818 |
| failure_rate | 0.0000 | 0.0000 |

The original analytics_consumer missed all inventory events — it started while `inventory_consumer` was still throttled and processing the backlog, so the inventory-events topic was largely empty when analytics first joined.

The replay used a fresh consumer group with `StartOffset=FirstOffset`, re-reading every event from offset 0. It captured all 818 reservations that the original run missed.

**The key lesson:** The data never left Kafka. A consumer that ran at the wrong time, with bad logic, or with a bug can always be fixed and re-run against the original stream. In RabbitMQ, those missed events would be permanently gone once consumed.

---

## Key Takeaways

| Property | Part B (RabbitMQ) | Part C (Kafka) |
|---|---|---|
| Message retention | Deleted after ack | Retained for configured period |
| Missed events | Gone forever | Replayable from any offset |
| Consumer falls behind | Queue backlog builds | Consumer lag grows, data safe |
| Multiple consumers | Compete for messages | Each group gets independent copy |
| Audit / reprocessing | Not possible | Native — just reset offset |

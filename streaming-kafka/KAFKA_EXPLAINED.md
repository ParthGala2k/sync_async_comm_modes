# Kafka — What We Built and Why It Works

---

## 1. The Core Idea: Kafka is a Log, Not a Queue

RabbitMQ is like a **post office** — it holds a letter until someone picks it up, then it's gone.  
Kafka is like a **newspaper printing press** — every edition is printed and stored on a shelf.  
Readers can come any time and read any edition, past or present.

```
RabbitMQ (queue)                    Kafka (log)
────────────────                    ───────────
 msg → [■ ■ ■ ■] → consumer         msg → [■ ■ ■ ■ ■ ■ ■ ■ ■ ■]
        consumed = deleted                  0  1  2  3  4  5  6  7  8  9
                                                        ▲           ▲
                                                   consumer A   end of log
                                                   (at offset 4)
```

Messages are **never deleted when read** — they sit there until the retention period expires (`KAFKA_LOG_RETENTION_HOURS: 2` in our setup).

---

## 2. Core Vocabulary

```
┌─────────────────────────────────────────────────────────┐
│  TOPIC  =  a named, ordered log of messages             │
│                                                         │
│  topic: order-events                                    │
│  ┌────┬────┬────┬────┬────┬────┐                        │
│  │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │  ← OFFSETS            │
│  └────┴────┴────┴────┴────┴────┘                        │
│   each slot = one message (immutable once written)      │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│  PARTITION  =  a topic can be split into shards         │
│               (we used 1 partition per topic for        │
│               simplicity — the lab only needs ordering) │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│  OFFSET  =  the position of a message in the log        │
│             Consumers track their own offset.           │
│             Kafka never pushes — consumers pull.        │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│  CONSUMER GROUP  =  a named team of consumers           │
│                     Each group has its OWN offset       │
│                     for each topic.                     │
│                     Two groups = two independent reads. │
└─────────────────────────────────────────────────────────┘
```

---

## 3. What We Actually Built

```
┌──────────────────────────────────────────────────────────────────────┐
│                         OUR KAFKA SETUP                              │
│                                                                      │
│  ┌─────────────────┐                                                 │
│  │  producer_order │  HTTP :8080                                     │
│  │  POST /order    │                                                 │
│  └────────┬────────┘                                                 │
│           │  writes message  (key = OrderID)                         │
│           ▼                                                          │
│  ╔════════════════════════════════════════╗                          │
│  ║  TOPIC: order-events                  ║                          │
│  ║  ┌────┬────┬────┬────┬────┬────┐      ║                          │
│  ║  │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ ... ║                          │
│  ║  └────┴────┴────┴────┴────┴────┘      ║                          │
│  ╚════════════════════════════════════════╝                          │
│           │                        │                                 │
│           │ (group: inventory-     │ (group: analytics-consumer-     │
│           │  consumer-group)       │  group reads this too)          │
│           ▼                        │                                 │
│  ┌─────────────────────┐           │                                 │
│  │  inventory_consumer │           │                                 │
│  │  reserves stock     │           │                                 │
│  └──────────┬──────────┘           │                                 │
│             │ writes result        │                                 │
│             ▼                      │                                 │
│  ╔════════════════════════════════════════╗                          │
│  ║  TOPIC: inventory-events              ║                          │
│  ║  ┌────┬────┬────┬────┬────┬────┐      ║                          │
│  ║  │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ ... ║                          │
│  ║  └────┴────┴────┴────┴────┴────┘      ║                          │
│  ╚════════════════════════════════════════╝                          │
│             │                      │                                 │
│             └──────────┬───────────┘                                 │
│                        ▼                                             │
│             ┌─────────────────────┐                                  │
│             │  analytics_consumer │  reads BOTH topics               │
│             │  counts orders,     │  prints metrics every 5s         │
│             │  reservations, etc. │  writes metrics.jsonl            │
│             └─────────────────────┘                                  │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 4. Message Keys and Ordering

Every order message was published with `key = OrderID`:

```
producer writes:
  key="ORD-A1"  →  offset 0
  key="ORD-B2"  →  offset 1
  key="ORD-A1"  →  offset 2   ← second event for same order
  key="ORD-C3"  →  offset 3

Kafka guarantees: all messages with the same key
go to the same partition → consumed in order.

So inventory_consumer always sees ORD-A1's events in sequence,
never out of order.
```

Without a key, Kafka distributes messages across partitions round-robin — fine for throughput, wrong if event order matters per entity.

---

## 5. Consumer Groups — Two Independent Readers

```
TOPIC: order-events
┌────┬────┬────┬────┬────┬────┬────┬────┐
│ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │ 7  │  (latest = 7)
└────┴────┴────┴────┴────┴────┴────┴────┘

Group A: inventory-consumer-group          offset = 6
                                              ▲
                                     read up to here

Group B: analytics-consumer-group          offset = 4
                                              ▲
                                     read up to here (behind)
```

- Group A and Group B are **completely independent**.
- Group B being behind does NOT slow down Group A.
- Adding Group C (a new analytics job) does NOT disturb A or B.
- Each group commits its own offset to Kafka.

**This is the opposite of RabbitMQ**, where one consumer acking a message removes it from everyone.

---

## 6. Consumer Lag (Test 1)

We set `THROTTLE_MS=100` on `inventory_consumer` — it slept 100ms between each message.  
The producer kept publishing at full speed.

```
BEFORE throttle removal:

  TOPIC: order-events
  ┌──┬──┬──┬──┬──┬──┬──┬──┬──┬──┬──┬──┬──┬──┬──┬──┐
  │0 │1 │2 │3 │4 │5 │6 │7 │8 │9 │10│11│12│13│14│15│  (latest=15)
  └──┴──┴──┴──┴──┴──┴──┴──┴──┴──┴──┴──┴──┴──┴──┴──┘
                    ▲
                    committed offset = 3
                    (consumer only got this far)

  LAG = latest_offset - committed_offset = 15 - 3 = 12

AFTER throttle removed:

  committed offset catches up to 15 → lag = 0
  No messages were lost. Producer never knew.
```

Kafka UI showed the lag number in the Consumer Groups tab.  
This is the observable metric ops teams alert on in production.

---

## 7. Replay (Test 2) — The Superpower

```
NORMAL RUN:
  analytics_consumer joined WHILE inventory_consumer was throttled.
  inventory-events topic was mostly empty at that moment.

  analytics saw:   819 orders   |   0 reservations   ← missed them!


REPLAY:
  Fresh consumer group, offset reset to 0 (StartOffset = FirstOffset).
  Re-reads EVERY event from the beginning of the log.

  TOPIC: inventory-events (log still has everything)
  ┌────┬────┬────┬────┬────┬────┬────┬────┐
  │ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │...│  818 messages still here
  └────┴────┴────┴────┴────┴────┴────┴────┘
     ▲
     start reading from here

  analytics saw:   819 orders   |   818 reservations  ← got them all!
```

The events never left Kafka. A consumer that started too late, had a bug, or ran with wrong logic can always be corrected and re-run.

**In RabbitMQ:** once `inventory_service` acked those messages, they were gone forever.

---

## 8. The Full Picture — Side by Side

```
                    KAFKA CLUSTER
          ┌─────────────────────────────┐
          │                             │
          │   topic: order-events       │
          │   [0][1][2][3][4][5]...     │◄── producer_order writes here
          │                             │
          │   topic: inventory-events   │
          │   [0][1][2][3][4][5]...     │◄── inventory_consumer writes here
          │                             │
          └──────────┬──────────────────┘
                     │
         ┌───────────┼───────────────────────┐
         │           │                       │
         ▼           ▼                       ▼
  inventory_    analytics_             (any future
  consumer      consumer               consumer
  group A       group B                group C)
  offset=own    offset=own             starts from 0
  lag tracked   reads both topics      replays history
```

---

## 9. Why Kafka vs RabbitMQ — One Line Each

| Question | RabbitMQ | Kafka |
|---|---|---|
| Where do messages go after ack? | Deleted | Still in the log |
| Can two consumers read the same message? | Only via fan-out topology | Yes, naturally — each group reads independently |
| Can I reprocess old events? | No | Yes — reset offset |
| What's the observable metric? | Queue depth | Consumer lag |
| Best mental model | Post office | Newspaper archive |

---

## 10. The Three-Line Summary

1. **Kafka stores every event in an ordered, immutable log** — consumers read at their own pace without affecting each other or the log.
2. **Consumer lag** is the distance between where a consumer is and the end of the log — it grows under load and shrinks when the consumer catches up.
3. **Replay** is re-reading the log from any past offset with a fresh consumer group — the original data is always there until the retention period expires.

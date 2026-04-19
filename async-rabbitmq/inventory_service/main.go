package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
	"lab/async-rabbitmq/broker"
	"lab/common/ids"
	"lab/common/models"
)

var (
	mu    sync.Mutex
	stock = map[string]int{
		"burger-classic": 1000,
		"pizza-slice":    1000,
		"salad-caesar":   1000,
		"coffee-latte":   1000,
	}

	// processed tracks EventIDs we have already handled.
	// This is the idempotency store.
	//
	// RabbitMQ guarantees at-least-once delivery: if our ack gets lost
	// (network blip, service crash after processing but before acking),
	// RabbitMQ re-delivers the message. Without this map, we'd decrement
	// stock twice for the same order.
	//
	// In production: use Redis or a DB so this survives restarts.
	// In this lab: in-memory is fine — resets on restart, which is fine
	// because restarted inventory also resets its stock counters.
	processed sync.Map // key: EventID (string) → value: true
)

type inventorySrv struct {
	ch *amqp.Channel
}

func (s *inventorySrv) handleMessage(msg amqp.Delivery) {
	// ── Step 1: Parse ────────────────────────────────────────────────────────
	// If the message body is not valid JSON or doesn't match our event shape,
	// this is a "poison message". Nacking without requeue routes it to the DLQ.
	// Key: never requeue a message you can't parse — it will loop forever
	// consuming CPU and blocking real messages.
	var event models.OrderPlacedEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		log.Printf("[INVENTORY] poison message (parse failed: %v) → DLQ", err)
		msg.Nack(false, false) // multiple=false, requeue=false → goes to DLX → DLQ
		return
	}

	// ── Step 2: Idempotency check ────────────────────────────────────────────
	// LoadOrStore: atomically "load if exists, store if not".
	// If `seen` is true, another goroutine (or a previous delivery) already
	// processed this EventID — skip it.
	if _, seen := processed.LoadOrStore(event.EventID, true); seen {
		log.Printf("[INVENTORY] duplicate event=%s order=%s — skipping", event.EventID, event.Order.ID)
		msg.Ack(false) // still ack: we've handled it (by skipping), don't requeue
		return
	}

	log.Printf("[INVENTORY] processing event=%s order=%s item=%s qty=%d",
		event.EventID, event.Order.ID, event.Order.ItemID, event.Order.Quantity)

	// ── Step 3: Reserve stock ────────────────────────────────────────────────
	mu.Lock()
	avail, exists := stock[event.Order.ItemID]
	canReserve := exists && avail >= event.Order.Quantity
	if canReserve {
		stock[event.Order.ItemID] -= event.Order.Quantity
	}
	mu.Unlock()

	if canReserve {
		s.publish(broker.KeyInventoryReserved, models.InventoryReservedEvent{
			EventID:    ids.NewEventID(),
			EventType:  models.EventInventoryReserved,
			OrderID:    event.Order.ID,
			ItemID:     event.Order.ItemID,
			Quantity:   event.Order.Quantity,
			OccurredAt: event.OccurredAt,
		})
		log.Printf("[INVENTORY] reserved %dx %s (remaining: %d)",
			event.Order.Quantity, event.Order.ItemID, stock[event.Order.ItemID])
	} else {
		reason := "insufficient stock"
		if !exists {
			reason = "unknown item: " + event.Order.ItemID
		}
		s.publish(broker.KeyInventoryFailed, models.InventoryFailedEvent{
			EventID:   ids.NewEventID(),
			EventType: models.EventInventoryFailed,
			OrderID:   event.Order.ID,
			Reason:    reason,
		})
		log.Printf("[INVENTORY] failed order=%s: %s", event.Order.ID, reason)
	}

	// Ack after successful processing (whether stock reserved or not).
	// We only nack for unrecoverable errors (poison messages above).
	msg.Ack(false)
}

func (s *inventorySrv) publish(routingKey string, payload any) {
	body, _ := json.Marshal(payload)
	if err := s.ch.PublishWithContext(
		context.Background(),
		broker.ExchangeMain, routingKey,
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	); err != nil {
		log.Printf("[INVENTORY] publish %s failed: %v", routingKey, err)
	}
}

// stockHandler exposes current stock levels so tests can assert on them.
// GET /stock  →  {"burger-classic": 998, ...}
func stockHandler(w http.ResponseWriter, _ *http.Request) {
	mu.Lock()
	snapshot := make(map[string]int, len(stock))
	for k, v := range stock {
		snapshot[k] = v
	}
	mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snapshot)
}

func main() {
	rabbitURL := envOr("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

	conn, err := broker.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("rabbitmq: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("open channel: %v", err)
	}
	defer ch.Close()

	if err := broker.SetupTopology(ch); err != nil {
		log.Fatalf("topology: %v", err)
	}

	// Prefetch = 1: process one message at a time before fetching the next.
	// This prevents one slow consumer from grabbing all messages and starving others.
	// For the backlog drain test, this makes the drain rate visible in logs.
	if err := ch.Qos(1, 0, false); err != nil {
		log.Fatalf("qos: %v", err)
	}

	msgs, err := ch.Consume(
		broker.QueueOrderPlaced,
		"inventory-consumer", // consumer tag — visible in RabbitMQ management UI
		false,                // autoAck=false: we ack manually after processing
		false, false, false, nil,
	)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	// Expose debug HTTP endpoint for tests
	go func() {
		http.HandleFunc("/stock", stockHandler)
		log.Printf("inventory_service stock debug on :8081")
		http.ListenAndServe(":8081", nil)
	}()

	srv := &inventorySrv{ch: ch}
	log.Printf("inventory_service consuming from %s", broker.QueueOrderPlaced)

	for msg := range msgs {
		srv.handleMessage(msg)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

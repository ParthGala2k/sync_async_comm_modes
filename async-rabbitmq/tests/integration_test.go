//go:build integration

// Run with: go test -tags integration -v -count=1 ./async-rabbitmq/tests/
// Requires: cd async-rabbitmq && docker compose up --build

package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"lab/async-rabbitmq/broker"
	"lab/common/ids"
	"lab/common/models"
)

const (
	orderServiceURL = "http://localhost:8080"
	inventoryURL    = "http://localhost:8081"
	amqpURL         = "amqp://guest:guest@localhost:5672/"
)

// ── Helpers ──────────────────────────────────────────────────────────────────

func placeOrder(t *testing.T, studentID, itemID string, qty int) string {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"student_id": studentID,
		"item_id":    itemID,
		"quantity":   qty,
	})
	resp, err := http.Post(orderServiceURL+"/order", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /order: %v", err)
	}
	defer resp.Body.Close()
	var result map[string]string
	json.NewDecoder(resp.Body).Decode(&result)
	t.Logf("  placed order_id=%s status=%s", result["order_id"], result["status"])
	return result["order_id"]
}

func getStock(t *testing.T, itemID string) int {
	t.Helper()
	resp, err := http.Get(inventoryURL + "/stock")
	if err != nil {
		t.Fatalf("GET /stock: %v", err)
	}
	defer resp.Body.Close()
	var stock map[string]int
	json.NewDecoder(resp.Body).Decode(&stock)
	return stock[itemID]
}

func amqpConnect(t *testing.T) (*amqp.Connection, *amqp.Channel) {
	t.Helper()
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatalf("amqp dial: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("amqp channel: %v", err)
	}
	if err := broker.SetupTopology(ch); err != nil {
		t.Fatalf("topology: %v", err)
	}
	return conn, ch
}

// ── Test 1: Happy path ───────────────────────────────────────────────────────

// TestOrderFlow verifies the full async pipeline:
// POST /order → order_service publishes → inventory consumes → inventory.reserved emitted
//
// WHY a temporary exclusive queue and not q.inventory.reserved directly:
// notification_service is also consuming q.inventory.reserved. RabbitMQ
// round-robins deliveries between consumers on the same queue, so the test
// would randomly lose messages to notification_service.
//
// By declaring a separate exclusive queue and binding it to the same exchange
// with the same routing key, BOTH queues receive every inventory.reserved event.
// The test gets its own independent copy — no competition.
func TestOrderFlow(t *testing.T) {
	conn, ch := amqpConnect(t)
	defer conn.Close()
	defer ch.Close()

	// Declare a temporary, exclusive, auto-delete queue.
	// name=""   → RabbitMQ assigns a unique generated name (e.g. amq.gen-Xyz...)
	// exclusive → only this connection can access it; deleted on disconnect
	// autoDelete → deleted when the last consumer unsubscribes
	tmpQ, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatalf("declare tmp queue: %v", err)
	}
	// Bind it to the main exchange with the inventory.reserved routing key.
	// Now every inventory.reserved publish goes to BOTH:
	//   q.inventory.reserved  (notification_service)
	//   tmpQ                  (this test)
	if err := ch.QueueBind(tmpQ.Name, broker.KeyInventoryReserved, broker.ExchangeMain, false, nil); err != nil {
		t.Fatalf("bind tmp queue: %v", err)
	}

	msgs, err := ch.Consume(tmpQ.Name, "test-flow", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume tmp queue: %v", err)
	}

	// Place order AFTER subscribing — avoids the race where inventory processes
	// and publishes before we even start listening.
	orderID := placeOrder(t, "student-001", "burger-classic", 1)

	t.Logf("waiting for inventory.reserved for order=%s ...", orderID)
	deadline := time.After(10 * time.Second)
	for {
		select {
		case msg := <-msgs:
			var event models.InventoryReservedEvent
			json.Unmarshal(msg.Body, &event)
			if event.OrderID == orderID {
				t.Logf("✓ inventory.reserved: order=%s item=%s qty=%d",
					event.OrderID, event.ItemID, event.Quantity)
				msg.Ack(false)
				return
			}
			// A different order's event (possible if tests ran before) — ack and skip
			msg.Ack(false)
		case <-deadline:
			t.Fatalf("timed out after 10s — check inventory_service logs in docker compose")
		}
	}
}

// ── Test 2: Idempotency ──────────────────────────────────────────────────────

// TestIdempotency publishes the SAME OrderPlacedEvent twice (identical EventID).
// inventory_service must process it exactly once — stock decremented by qty, not 2×qty.
//
// This simulates RabbitMQ's at-least-once delivery: if the consumer crashes
// after processing but before acking, RabbitMQ re-delivers the message.
// Without idempotency protection, stock would go negative over time.
func TestIdempotency(t *testing.T) {
	before := getStock(t, "pizza-slice")
	t.Logf("stock before: pizza-slice = %d", before)

	conn, ch := amqpConnect(t)
	defer conn.Close()
	defer ch.Close()

	// Build the event ONCE. We'll publish the exact same bytes twice.
	// The EventID is what inventory_service uses for its idempotency check.
	event := models.OrderPlacedEvent{
		EventID:    fmt.Sprintf("TEST-IDEM-%d", time.Now().UnixNano()), // unique per test run
		EventType:  models.EventOrderPlaced,
		Order: models.Order{
			ID:        ids.NewOrderID(),
			StudentID: "student-idem",
			ItemID:    "pizza-slice",
			Quantity:  2,
		},
		OccurredAt: time.Now(),
	}

	body, _ := json.Marshal(event)
	pub := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    event.EventID,
		Body:         body,
	}

	// Publish twice — simulating a redelivery after a consumer crash
	for i := range 2 {
		ch.PublishWithContext(t.Context(),
			broker.ExchangeMain, broker.KeyOrderPlaced, false, false, pub)
		t.Logf("  published delivery #%d (EventID=%s)", i+1, event.EventID)
	}

	// Give inventory time to consume both messages
	time.Sleep(3 * time.Second)

	after := getStock(t, "pizza-slice")
	t.Logf("stock after: pizza-slice = %d (expected %d)", after, before-2)

	if after == before-4 {
		t.Errorf("✗ idempotency FAILED: stock dropped by 4 — both deliveries were processed")
	} else if after == before-2 {
		t.Logf("✓ idempotency OK: stock dropped by exactly 2 despite two deliveries")
	} else {
		t.Errorf("unexpected stock value: before=%d after=%d", before, after)
	}
}

// ── Test 3: Dead-letter queue ────────────────────────────────────────────────

// TestDLQ publishes a malformed (unparseable) message directly to the exchange.
// inventory_service will fail to unmarshal it, nack without requeue, and
// RabbitMQ will route it to the dead-letter queue automatically.
//
// Check the DLQ in the management UI: http://localhost:15672 → Queues → q.dead.letters
func TestDLQ(t *testing.T) {
	conn, ch := amqpConnect(t)
	defer conn.Close()
	defer ch.Close()

	// Clear the DLQ before publishing so we don't pick up old messages
	purged, err := ch.QueuePurge(broker.QueueDeadLetters, false)
	if err != nil {
		t.Logf("  purge DLQ: %v (may be first run)", err)
	} else {
		t.Logf("  purged %d old messages from DLQ", purged)
	}

	// Publish deliberately broken JSON — inventory_service cannot unmarshal this
	brokenBody := []byte(`{"event_type": "order.placed", "broken_json": `)
	ch.PublishWithContext(t.Context(),
		broker.ExchangeMain, broker.KeyOrderPlaced, false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         brokenBody,
		},
	)
	t.Log("  published malformed message to order.placed")
	t.Log("  waiting for inventory_service to reject it → DLQ ...")

	// Wait for inventory to nack it (triggers DLQ routing)
	time.Sleep(3 * time.Second)

	// Consume from DLQ to verify the message arrived there
	dlqMsgs, err := ch.Consume(
		broker.QueueDeadLetters, "test-dlq",
		false, false, false, false, nil,
	)
	if err != nil {
		t.Fatalf("consume DLQ: %v", err)
	}
	defer ch.Cancel("test-dlq", false)

	select {
	case msg := <-dlqMsgs:
		t.Logf("✓ DLQ received rejected message (length=%d bytes)", len(msg.Body))
		t.Logf("  body: %s", string(msg.Body))
		msg.Ack(false)
	case <-time.After(5 * time.Second):
		t.Error("✗ timed out — no message appeared in DLQ")
	}
}

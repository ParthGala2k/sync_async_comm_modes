package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"lab/async-rabbitmq/broker"
	"lab/common/ids"
	"lab/common/models"
)

// store holds orders in memory. In production this is a database.
// We need it so the student can query order status after placement.
var store sync.Map // key: orderID → value: models.Order

type app struct {
	ch *amqp.Channel
}

// handlePlaceOrder is the single HTTP endpoint students call.
// POST /order  body: {"student_id":"...", "item_id":"...", "quantity": N}
func (a *app) handlePlaceOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		StudentID string `json:"student_id"`
		ItemID    string `json:"item_id"`
		Quantity  int    `json:"quantity"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}

	order := models.Order{
		ID:        ids.NewOrderID(),
		StudentID: req.StudentID,
		ItemID:    req.ItemID,
		Quantity:  req.Quantity,
		Status:    models.StatusPending,
		CreatedAt: time.Now(),
	}
	store.Store(order.ID, order)

	// Wrap the order in an event envelope.
	// EventID is the idempotency key — inventory_service uses it to detect
	// duplicate deliveries and skip re-processing.
	event := models.OrderPlacedEvent{
		EventID:    ids.NewEventID(),
		EventType:  models.EventOrderPlaced,
		Order:      order,
		OccurredAt: time.Now(),
	}

	body, err := json.Marshal(event)
	if err != nil {
		http.Error(w, "marshal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// ── THE KEY MOMENT ───────────────────────────────────────────────────────
	// We publish to RabbitMQ and return immediately.
	// We do NOT call inventory_service or notification_service.
	// They will pick up the message whenever they are ready — even if that
	// is 60 seconds from now (backlog drain test).
	//
	// DeliveryMode: Persistent → message survives a RabbitMQ restart.
	// MessageId: EventID → visible in the management UI for debugging.
	err = a.ch.PublishWithContext(
		context.Background(),
		broker.ExchangeMain, broker.KeyOrderPlaced,
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    event.EventID,
			Body:         body,
		},
	)
	if err != nil {
		http.Error(w, "publish failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("[ORDER] published order=%s event=%s item=%s qty=%d",
		order.ID, event.EventID, order.ItemID, order.Quantity)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"order_id": order.ID,
		"status":   "pending",
		"message":  "order received — processing asynchronously",
	})
}

// handleGetOrder lets tests check what was stored.
// GET /order/{id}
func (a *app) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	v, ok := store.Load(r.PathValue("id"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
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

	a := &app{ch: ch}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /order", a.handlePlaceOrder)
	mux.HandleFunc("GET /order/{id}", a.handleGetOrder)

	addr := ":8080"
	log.Printf("order_service up on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("http: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

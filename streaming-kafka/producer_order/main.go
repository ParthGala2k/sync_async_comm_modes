package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"lab/common/ids"
	"lab/common/models"
)

const topicOrderEvents = "order-events"

type app struct {
	writer *kafka.Writer
}

func (a *app) handlePlaceOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		StudentID string `json:"student_id"`
		ItemID    string `json:"item_id"`
		Quantity  int    `json:"quantity"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	event := models.OrderPlacedEvent{
		EventID:   ids.NewEventID(),
		EventType: models.EventOrderPlaced,
		Order: models.Order{
			ID:        ids.NewOrderID(),
			StudentID: req.StudentID,
			ItemID:    req.ItemID,
			Quantity:  req.Quantity,
			Status:    models.StatusPending,
			CreatedAt: time.Now(),
		},
		OccurredAt: time.Now(),
	}

	body, _ := json.Marshal(event)

	// Message key = OrderID.
	// Kafka uses the key to route messages to partitions.
	// All events for the same order go to the same partition → guaranteed order.
	// Consumers of that partition see all order events in sequence.
	err := a.writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(event.Order.ID),
		Value: body,
	})
	if err != nil {
		http.Error(w, "kafka write failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("[PRODUCER] order=%s event=%s item=%s", event.Order.ID, event.EventID, event.Order.ItemID)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"order_id": event.Order.ID,
		"status":   "pending",
	})
}

func main() {
	broker := envOr("KAFKA_BROKER", "localhost:19092")

	// kafka.Writer handles batching, retries, and leader discovery automatically.
	// RequiredAcks = -1 (All): the leader waits for all in-sync replicas to ack
	// before confirming the write. Prevents data loss on leader failure.
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(broker),
		Topic:                  topicOrderEvents,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
	}
	defer writer.Close()

	a := &app{writer: writer}
	http.HandleFunc("POST /order", a.handlePlaceOrder)

	log.Printf("producer_order up on :8080 → kafka=%s topic=%s", broker, topicOrderEvents)
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

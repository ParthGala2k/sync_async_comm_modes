package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"lab/common/ids"
	"lab/common/models"
)

const (
	topicOrderEvents     = "order-events"
	topicInventoryEvents = "inventory-events"
	groupID              = "inventory-consumer-group"
)

var (
	mu    sync.Mutex
	stock = map[string]int{
		"burger-classic": 100000,
		"pizza-slice":    100000,
		"salad-caesar":   100000,
		"coffee-latte":   100000,
	}
)

func main() {
	broker := envOr("KAFKA_BROKER", "localhost:19092")
	throttleMs := throttleDuration()

	// Reader joins a consumer group.
	// Kafka distributes topic partitions across all readers in the same GroupID.
	// If you scale to 3 instances of inventory_consumer, each gets some partitions —
	// horizontal scaling without any code changes.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{broker},
		Topic:    topicOrderEvents,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
		// GroupID consumers start from the last committed offset by default.
		// This is different from Part B (RabbitMQ) where a new consumer
		// only sees new messages. Here we can change this to replay old ones.
	})
	defer reader.Close()

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(broker),
		Topic:                  topicInventoryEvents,
		Balancer:               &kafka.LeastBytes{},
		AllowAutoTopicCreation: true,
	}
	defer writer.Close()

	log.Printf("inventory_consumer started → broker=%s group=%s throttle=%s",
		broker, groupID, throttleMs)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("[INVENTORY] read error: %v", err)
			break
		}

		// THROTTLE_MS: slow down processing to demonstrate consumer lag.
		// In Kafka UI you'll see the consumer's committed offset fall further
		// behind the latest offset — that gap is the lag.
		if throttleMs > 0 {
			time.Sleep(throttleMs)
		}

		var event models.OrderPlacedEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("[INVENTORY] bad message at offset %d: %v", msg.Offset, err)
			continue // In Kafka we just skip bad messages — no DLQ by default
		}

		log.Printf("[INVENTORY] offset=%d order=%s item=%s qty=%d",
			msg.Offset, event.Order.ID, event.Order.ItemID, event.Order.Quantity)

		mu.Lock()
		avail := stock[event.Order.ItemID]
		canReserve := avail >= event.Order.Quantity
		if canReserve {
			stock[event.Order.ItemID] -= event.Order.Quantity
		}
		mu.Unlock()

		var outEvent any
		if canReserve {
			outEvent = models.InventoryReservedEvent{
				EventID:    ids.NewEventID(),
				EventType:  models.EventInventoryReserved,
				OrderID:    event.Order.ID,
				ItemID:     event.Order.ItemID,
				Quantity:   event.Order.Quantity,
				OccurredAt: time.Now(),
			}
		} else {
			outEvent = models.InventoryFailedEvent{
				EventID:   ids.NewEventID(),
				EventType: models.EventInventoryFailed,
				OrderID:   event.Order.ID,
				Reason:    "insufficient stock",
			}
		}

		body, _ := json.Marshal(outEvent)
		writer.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(event.Order.ID),
			Value: body,
		})
	}
}

func throttleDuration() time.Duration {
	if v := os.Getenv("THROTTLE_MS"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return 0
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

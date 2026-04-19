package main

import (
	"encoding/json"
	"log"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
	"lab/async-rabbitmq/broker"
	"lab/common/models"
)

func handleMessage(msg amqp.Delivery) {
	var event models.InventoryReservedEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		log.Printf("[NOTIFY] poison message: %v → DLQ", err)
		msg.Nack(false, false)
		return
	}

	// In production: call Twilio/Firebase/APNS here.
	// Note: this service has NO knowledge of order_service or inventory_service.
	// It just reacts to a queue. You could swap it out, scale it independently,
	// or add a second notification service consuming the same queue — all without
	// touching any other service.
	log.Printf("[NOTIFY] order=%s item=%s qty=%d — student notified ✓",
		event.OrderID, event.ItemID, event.Quantity)

	msg.Ack(false)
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

	if err := ch.Qos(1, 0, false); err != nil {
		log.Fatalf("qos: %v", err)
	}

	msgs, err := ch.Consume(
		broker.QueueInventoryReserved,
		"notification-consumer",
		false, false, false, false, nil,
	)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	log.Printf("notification_service consuming from %s", broker.QueueInventoryReserved)

	for msg := range msgs {
		handleMessage(msg)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

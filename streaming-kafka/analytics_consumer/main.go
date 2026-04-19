package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"lab/common/models"
)

const (
	topicOrderEvents     = "order-events"
	topicInventoryEvents = "inventory-events"
)

// metrics holds running counters updated by both consumer goroutines.
type metrics struct {
	mu           sync.Mutex
	totalOrders  int
	totalReserved int
	totalFailed  int
	startTime    time.Time
}

func (m *metrics) recordOrder() {
	m.mu.Lock()
	m.totalOrders++
	m.mu.Unlock()
}

func (m *metrics) recordReserved() {
	m.mu.Lock()
	m.totalReserved++
	m.mu.Unlock()
}

func (m *metrics) recordFailed() {
	m.mu.Lock()
	m.totalFailed++
	m.mu.Unlock()
}

func (m *metrics) snapshot() map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()

	elapsed := time.Since(m.startTime).Minutes()
	ordersPerMin := 0.0
	if elapsed > 0 {
		ordersPerMin = float64(m.totalOrders) / elapsed
	}
	total := m.totalReserved + m.totalFailed
	failureRate := 0.0
	if total > 0 {
		failureRate = float64(m.totalFailed) / float64(total)
	}
	return map[string]any{
		"total_orders":    m.totalOrders,
		"total_reserved":  m.totalReserved,
		"total_failed":    m.totalFailed,
		"orders_per_min":  fmt.Sprintf("%.2f", ordersPerMin),
		"failure_rate":    fmt.Sprintf("%.4f", failureRate),
		"elapsed_minutes": fmt.Sprintf("%.2f", elapsed),
		"recorded_at":     time.Now().UTC().Format(time.RFC3339),
	}
}

func newReader(broker, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     groupID,
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset, // new group always starts from beginning
	})
}

func main() {
	broker := envOr("KAFKA_BROKER", "localhost:19092")

	// REPLAY=true → use a timestamped group ID so we start from offset 0.
	// The original group's offsets are untouched — this is a completely
	// independent read of the same log.
	//
	// This is the fundamental difference from RabbitMQ:
	// in RabbitMQ, once a message is acked it's gone.
	// Here the data is still in the Kafka log — we just read it again.
	groupSuffix := "analytics-group"
	if os.Getenv("REPLAY") == "true" {
		groupSuffix = fmt.Sprintf("analytics-replay-%d", time.Now().Unix())
		log.Printf("[ANALYTICS] REPLAY mode — starting from offset 0 with group=%s", groupSuffix)
	}

	m := &metrics{startTime: time.Now()}

	orderReader := newReader(broker, topicOrderEvents, "order-"+groupSuffix)
	invReader := newReader(broker, topicInventoryEvents, "inv-"+groupSuffix)
	defer orderReader.Close()
	defer invReader.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Goroutine 1: count orders placed
	go func() {
		for {
			msg, err := orderReader.ReadMessage(ctx)
			if err != nil {
				return // context cancelled
			}
			var event models.OrderPlacedEvent
			if json.Unmarshal(msg.Value, &event) == nil {
				m.recordOrder()
			}
		}
	}()

	// Goroutine 2: count reserved vs failed
	go func() {
		for {
			msg, err := invReader.ReadMessage(ctx)
			if err != nil {
				return
			}
			// Peek at the event_type field to route without full unmarshal
			var peek struct {
				EventType models.EventType `json:"event_type"`
			}
			if json.Unmarshal(msg.Value, &peek) != nil {
				continue
			}
			switch peek.EventType {
			case models.EventInventoryReserved:
				m.recordReserved()
			case models.EventInventoryFailed:
				m.recordFailed()
			}
		}
	}()

	// Print metrics every 5 seconds
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	// Write final metrics to file on exit
	outFile, err := os.OpenFile("metrics.jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("[ANALYTICS] warning: could not open metrics.jsonl: %v", err)
	}

	for {
		select {
		case <-ticker.C:
			snap := m.snapshot()
			line, _ := json.Marshal(snap)
			log.Printf("[ANALYTICS] %s", string(line))
			if outFile != nil {
				fmt.Fprintln(outFile, string(line))
			}
		case <-ctx.Done():
			// Final snapshot on shutdown
			snap := m.snapshot()
			line, _ := json.Marshal(snap)
			log.Printf("[ANALYTICS] FINAL: %s", string(line))
			if outFile != nil {
				fmt.Fprintln(outFile, string(line))
				outFile.Close()
			}
			return
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

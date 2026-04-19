// Package broker is the single source of truth for RabbitMQ topology.
// Every service imports this package to get exchange names, queue names,
// routing keys, and the shared connection/topology setup.
//
// Why centralise this? If you rename a queue in inventory_service but forget
// to update order_service, messages get lost silently. One package, one truth.
package broker

import (
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ── Names ────────────────────────────────────────────────────────────────────

const (
	// ExchangeMain is the topic exchange all services publish to.
	// Topic exchanges route by pattern-matching routing keys.
	// e.g. "order.placed" matches the binding key "order.*"
	ExchangeMain = "food.events"

	// ExchangeDLX is the dead-letter exchange.
	// Rejected messages (nack, no-requeue) are re-routed here automatically
	// by RabbitMQ — no code needed on the publisher side.
	ExchangeDLX = "food.dlx"

	// Queues
	QueueOrderPlaced       = "q.order.placed"
	QueueInventoryReserved = "q.inventory.reserved"
	QueueInventoryFailed   = "q.inventory.failed"
	QueueDeadLetters       = "q.dead.letters" // all rejected messages land here

	// Routing keys — must match queue bindings exactly.
	KeyOrderPlaced       = "order.placed"
	KeyInventoryReserved = "inventory.reserved"
	KeyInventoryFailed   = "inventory.failed"
)

// ── Connection ───────────────────────────────────────────────────────────────

// Dial connects to RabbitMQ with linear backoff (up to 10 attempts).
//
// Why retry? RabbitMQ takes ~5–10s to be truly ready after its healthcheck
// passes. Without retries, services that start a fraction of a second too
// early get a connection refused and die. Docker's depends_on healthcheck
// reduces the window but doesn't eliminate it entirely.
func Dial(url string) (*amqp.Connection, error) {
	var (
		conn *amqp.Connection
		err  error
	)
	for attempt := range 10 {
		conn, err = amqp.Dial(url)
		if err == nil {
			log.Printf("[broker] connected to RabbitMQ")
			return conn, nil
		}
		wait := time.Duration(attempt+1) * time.Second
		log.Printf("[broker] attempt %d/10 failed: %v — retrying in %s", attempt+1, err, wait)
		time.Sleep(wait)
	}
	return nil, fmt.Errorf("could not connect after 10 attempts: %w", err)
}

// ── Topology ─────────────────────────────────────────────────────────────────

// SetupTopology declares all exchanges, queues, and bindings.
// It is idempotent — RabbitMQ ignores re-declarations when parameters match,
// so every service can safely call this on startup without conflicts.
func SetupTopology(ch *amqp.Channel) error {
	// 1. Main topic exchange ──────────────────────────────────────────────────
	//    durable=true: survives RabbitMQ restart
	//    autoDelete=false: not deleted when last consumer disconnects
	if err := ch.ExchangeDeclare(
		ExchangeMain, "topic", true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare exchange %s: %w", ExchangeMain, err)
	}

	// 2. Dead-letter exchange (fanout) ────────────────────────────────────────
	//    Fanout ignores routing keys and broadcasts to all bound queues.
	//    We only bind one queue (DLQ), so all dead letters go there.
	if err := ch.ExchangeDeclare(
		ExchangeDLX, "fanout", true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare exchange %s: %w", ExchangeDLX, err)
	}

	// 3. Dead-letter queue ────────────────────────────────────────────────────
	if _, err := ch.QueueDeclare(
		QueueDeadLetters, true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare queue %s: %w", QueueDeadLetters, err)
	}
	// Bind DLQ to DLX with wildcard "#" (matches any routing key)
	if err := ch.QueueBind(QueueDeadLetters, "#", ExchangeDLX, false, nil); err != nil {
		return fmt.Errorf("bind DLQ: %w", err)
	}

	// 4. Main queues — each configured to route dead letters to ExchangeDLX ──
	//    x-dead-letter-exchange: when a message is nacked(requeue=false) or
	//    expires, RabbitMQ republishes it to this exchange instead of dropping it.
	dlxArgs := amqp.Table{"x-dead-letter-exchange": ExchangeDLX}

	mainQueues := []struct {
		name    string
		bindKey string
	}{
		{QueueOrderPlaced, KeyOrderPlaced},
		{QueueInventoryReserved, KeyInventoryReserved},
		{QueueInventoryFailed, KeyInventoryFailed},
	}

	for _, q := range mainQueues {
		if _, err := ch.QueueDeclare(
			q.name, true, false, false, false, dlxArgs,
		); err != nil {
			return fmt.Errorf("declare queue %s: %w", q.name, err)
		}
		if err := ch.QueueBind(q.name, q.bindKey, ExchangeMain, false, nil); err != nil {
			return fmt.Errorf("bind %s → %s: %w", q.bindKey, q.name, err)
		}
	}

	log.Printf("[broker] topology ready: exchange=%s dlx=%s queues=%d",
		ExchangeMain, ExchangeDLX, len(mainQueues)+1)
	return nil
}

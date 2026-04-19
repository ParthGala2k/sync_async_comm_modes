// Package models contains the core domain types shared across all three
// communication patterns (gRPC, RabbitMQ, Kafka).
//
// IMPORTANT DISTINCTION:
//   - These structs are the domain model — what the business logic thinks about.
//   - The generated proto structs (foodv1.PlaceOrderRequest etc.) are the
//     wire/transport model — what travels over the network in Part A.
//   - In Parts B and C there is no proto wire format. These structs get
//     JSON-serialized into RabbitMQ message bodies and Kafka record values.
package models

import "time"

// OrderStatus represents the lifecycle of a campus food order.
type OrderStatus string

const (
	StatusPending   OrderStatus = "pending"
	StatusConfirmed OrderStatus = "confirmed"
	StatusFailed    OrderStatus = "failed"
)

// Order is the central entity of the system.
// It is created by OrderService and referenced by every downstream service.
type Order struct {
	ID        string      `json:"id"`
	StudentID string      `json:"student_id"`
	ItemID    string      `json:"item_id"`
	Quantity  int         `json:"quantity"`
	Status    OrderStatus `json:"status"`
	CreatedAt time.Time   `json:"created_at"`
}

// FoodItem is tracked by InventoryService.
// Stock is decremented when an order is reserved.
type FoodItem struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Stock int    `json:"stock"`
}

// DefaultMenu is a fixed in-memory menu used by all three implementations.
// Real services would read from a database; we keep it simple for the lab.
var DefaultMenu = []FoodItem{
	{ID: "burger-classic", Name: "Classic Burger", Stock: 50},
	{ID: "pizza-slice", Name: "Pizza Slice", Stock: 30},
	{ID: "salad-caesar", Name: "Caesar Salad", Stock: 20},
	{ID: "coffee-latte", Name: "Latte", Stock: 100},
}

// ── Async Event types (used in Parts B and C) ────────────────────────────────
//
// Events are the async alternative to direct gRPC calls.
// Instead of OrderService calling InventoryService directly (Part A),
// it publishes an OrderPlacedEvent to a queue/topic. InventoryService
// picks it up whenever it is ready — no blocking, no tight coupling.

// EventType is a string tag on every event so consumers can identify and
// route messages without inspecting the full payload.
type EventType string

const (
	EventOrderPlaced       EventType = "order.placed"
	EventInventoryReserved EventType = "inventory.reserved"
	EventInventoryFailed   EventType = "inventory.failed"
)

// OrderPlacedEvent is published by OrderService the moment it accepts an order.
// InventoryService and any other interested party consume this.
type OrderPlacedEvent struct {
	// EventID is unique per event emission and is the idempotency key.
	// If InventoryService sees the same EventID twice, it skips processing.
	// This matters because RabbitMQ/Kafka both guarantee at-least-once delivery —
	// duplicates are normal, not exceptional.
	EventID    string    `json:"event_id"`
	EventType  EventType `json:"event_type"`
	Order      Order     `json:"order"`
	OccurredAt time.Time `json:"occurred_at"`
}

// InventoryReservedEvent is published by InventoryService on successful reservation.
// NotificationService consumes this to send the student a confirmation.
type InventoryReservedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  EventType `json:"event_type"`
	OrderID    string    `json:"order_id"`
	ItemID     string    `json:"item_id"`
	Quantity   int       `json:"quantity"`
	OccurredAt time.Time `json:"occurred_at"`
}

// InventoryFailedEvent is published by InventoryService when it cannot reserve stock.
// OrderService (or a saga coordinator) would consume this to compensate.
type InventoryFailedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  EventType `json:"event_type"`
	OrderID    string    `json:"order_id"`
	Reason     string    `json:"reason"` // e.g. "insufficient stock"
	OccurredAt time.Time `json:"occurred_at"`
}

package main

import (
	"context"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	foodv1 "lab/common/gen/food/v1"
)

// mu guards the stock map.
// gRPC runs each incoming RPC in its own goroutine, so concurrent reads/writes
// to a plain map would be a data race. sync.Mutex serialises access.
var (
	mu    sync.Mutex
	stock = map[string]int{
		"burger-classic": 1000,
		"pizza-slice":    1000,
		"salad-caesar":   1000,
		"coffee-latte":   1000,
	}
)

type server struct{}

func (s *server) ReserveItem(ctx context.Context, req *foodv1.ReserveItemRequest) (*foodv1.ReserveItemResponse, error) {
	log.Printf("[INVENTORY] order=%s item=%s qty=%d", req.OrderId, req.ItemId, req.Quantity)

	// ── Failure injection ────────────────────────────────────────────────────
	//
	// SLOW_MODE: simulates a slow database or downstream service.
	// When this is true every request takes ≥2s.
	// Because order_service calls us synchronously, it blocks for the full 2s.
	// That latency is directly visible to the student making the order.
	if os.Getenv("SLOW_MODE") == "true" {
		log.Println("  [SLOW_MODE] injecting 2s delay")
		time.Sleep(2 * time.Second)
	}

	// FAIL_MODE: simulates a total service outage.
	// We return a gRPC status error with code Unavailable.
	// order_service will receive this as a Go error value and must handle it.
	// Without FAIL_MODE, the student gets an error immediately (no timeout wait).
	if os.Getenv("FAIL_MODE") == "true" {
		log.Println("  [FAIL_MODE] returning Unavailable")
		return nil, status.Error(codes.Unavailable, "inventory is overloaded — try again later")
	}
	// ── End failure injection ─────────────────────────────────────────────────

	mu.Lock()
	defer mu.Unlock()

	avail, exists := stock[req.ItemId]
	if !exists {
		return &foodv1.ReserveItemResponse{
			Success: false,
			Message: "unknown item: " + req.ItemId,
		}, nil
	}
	if avail < int(req.Quantity) {
		return &foodv1.ReserveItemResponse{
			Success: false,
			Message: "insufficient stock",
		}, nil
	}

	stock[req.ItemId] -= int(req.Quantity)
	log.Printf("  reserved %dx %s (stock remaining: %d)", req.Quantity, req.ItemId, stock[req.ItemId])

	return &foodv1.ReserveItemResponse{Success: true, Message: "reserved"}, nil
}

func main() {
	const addr = ":50052"

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen %s: %v", addr, err)
	}

	grpcServer := grpc.NewServer()
	foodv1.RegisterInventoryServiceServer(grpcServer, &server{})

	log.Printf("inventory_service up on %s  SLOW_MODE=%s  FAIL_MODE=%s",
		addr, os.Getenv("SLOW_MODE"), os.Getenv("FAIL_MODE"))

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

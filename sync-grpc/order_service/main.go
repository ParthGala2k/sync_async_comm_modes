package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	foodv1 "lab/common/gen/food/v1"
	"lab/common/ids"
)

// clients holds the gRPC stubs for downstream services.
// A stub is a thin generated wrapper — calling invClient.ReserveItem(...)
// internally serialises the request to protobuf, sends it over TCP,
// waits for the response, deserialises it, and returns — all transparently.
type clients struct {
	inv   foodv1.InventoryServiceClient
	notif foodv1.NotificationServiceClient
}

type server struct{ c clients }

func (s *server) PlaceOrder(ctx context.Context, req *foodv1.PlaceOrderRequest) (*foodv1.PlaceOrderResponse, error) {
	orderID := ids.NewOrderID()
	log.Printf("[ORDER] new order id=%s student=%s item=%s qty=%d",
		orderID, req.StudentId, req.ItemId, req.Quantity)

	// ── Call 1: Reserve inventory ─────────────────────────────────────────────
	//
	// context.WithTimeout wraps the parent context with a deadline.
	// If inventory doesn't respond within inventoryTimeout(), the RPC returns
	// with codes.DeadlineExceeded — no need to write a manual timeout loop.
	//
	// THE BLOCKING MOMENT: this goroutine is now parked waiting for a TCP
	// response from inventory_service. If inventory is slow (SLOW_MODE=true),
	// this line takes 2s+. The student's HTTP/gRPC call also takes 2s+.
	// That is synchronous coupling in action.
	invCtx, invCancel := context.WithTimeout(ctx, inventoryTimeout())
	defer invCancel()

	invResp, err := s.c.inv.ReserveItem(invCtx, &foodv1.ReserveItemRequest{
		OrderId:  orderID,
		ItemId:   req.ItemId,
		Quantity: req.Quantity,
	})
	if err != nil {
		// err here is a gRPC status error — it carries a codes.Code.
		// Common codes you'll see in tests:
		//   codes.Unavailable      → FAIL_MODE=true in inventory
		//   codes.DeadlineExceeded → SLOW_MODE=true + short INVENTORY_TIMEOUT_SEC
		st, _ := status.FromError(err)
		log.Printf("  [ORDER] inventory RPC failed: %s — %s", st.Code(), st.Message())
		return &foodv1.PlaceOrderResponse{
			OrderId: orderID,
			Status:  "failed",
			Message: fmt.Sprintf("inventory error (%s): %s", st.Code(), st.Message()),
		}, nil
	}

	if !invResp.Success {
		// This is a business failure (out of stock, unknown item).
		// Different from the error above: the RPC succeeded, but the answer is "no".
		log.Printf("  [ORDER] inventory rejected: %s", invResp.Message)
		return &foodv1.PlaceOrderResponse{
			OrderId: orderID,
			Status:  "failed",
			Message: invResp.Message,
		}, nil
	}

	// ── Call 2: Send notification ─────────────────────────────────────────────
	//
	// Notice that we only reach here AFTER inventory confirmed the reservation.
	// The student is still blocked — they haven't received a response yet.
	// We're about to make a SECOND synchronous call just to send a notification.
	//
	// Ask yourself: does the student need to wait for the notification to be sent
	// before they know their order is confirmed? The answer is no — but in sync
	// mode they have no choice. This is the exact motivation for Part B (async).
	notifCtx, notifCancel := context.WithTimeout(ctx, 3*time.Second)
	defer notifCancel()

	_, notifErr := s.c.notif.SendNotification(notifCtx, &foodv1.SendNotificationRequest{
		OrderId:   orderID,
		StudentId: req.StudentId,
		Message:   fmt.Sprintf("Your %s is confirmed! Order ID: %s", req.ItemId, orderID),
	})
	if notifErr != nil {
		// Notification failure is non-fatal — the food is reserved regardless.
		// We log it but still return success to the student.
		// Even so, we still blocked waiting for it to fail.
		log.Printf("  [ORDER] notification failed (non-fatal): %v", notifErr)
	}

	log.Printf("  [ORDER] confirmed order=%s", orderID)
	return &foodv1.PlaceOrderResponse{
		OrderId: orderID,
		Status:  "confirmed",
		Message: "order placed — your food is being prepared",
	}, nil
}

// inventoryTimeout reads INVENTORY_TIMEOUT_SEC from env (default 10s).
// To demonstrate timeout behaviour alongside SLOW_MODE=true, set this to 1.
func inventoryTimeout() time.Duration {
	if v := os.Getenv("INVENTORY_TIMEOUT_SEC"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil {
			return time.Duration(secs) * time.Second
		}
	}
	return 10 * time.Second
}

// dial creates a gRPC connection to addr.
// insecure.NewCredentials() disables TLS — fine for Docker internal networking.
// In production you'd use TLS or mTLS here.
func dial(addr string) *grpc.ClientConn {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial %s: %v", addr, err)
	}
	return conn
}

func main() {
	invAddr := envOr("INVENTORY_ADDR", "localhost:50052")
	notifAddr := envOr("NOTIFICATION_ADDR", "localhost:50053")

	// gRPC connections are lazy — no actual TCP connection happens here.
	// The first RPC call triggers the handshake.
	invConn := dial(invAddr)
	defer invConn.Close()
	notifConn := dial(notifAddr)
	defer notifConn.Close()

	c := clients{
		inv:   foodv1.NewInventoryServiceClient(invConn),
		notif: foodv1.NewNotificationServiceClient(notifConn),
	}

	const addr = ":50051"
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen %s: %v", addr, err)
	}

	grpcServer := grpc.NewServer()
	foodv1.RegisterOrderServiceServer(grpcServer, &server{c: c})

	log.Printf("order_service up on %s → inventory=%s notification=%s (timeout=%s)",
		addr, invAddr, notifAddr, inventoryTimeout())

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

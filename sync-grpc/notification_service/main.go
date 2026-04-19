package main

import (
	"context"
	"log"
	"net"

	"google.golang.org/grpc"
	foodv1 "lab/common/gen/food/v1"
)

// server implements the generated NotificationServiceServer interface.
// The interface was generated from notification.proto by protoc.
// If your struct doesn't implement every method in the interface,
// the Go compiler will refuse to build — that's proto's contract enforcement at work.
type server struct{}

func (s *server) SendNotification(_ context.Context, req *foodv1.SendNotificationRequest) (*foodv1.SendNotificationResponse, error) {
	// In production this would call Twilio / Firebase / APNS.
	// For the lab, a log line is enough to prove the call reached here.
	log.Printf("[NOTIFY] order=%s student=%s → %q", req.OrderId, req.StudentId, req.Message)
	return &foodv1.SendNotificationResponse{Sent: true}, nil
}

func main() {
	const addr = ":50053"

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen %s: %v", addr, err)
	}

	// grpc.NewServer() creates the server engine.
	// You can attach interceptors (middleware) here later — logging, auth, metrics.
	// For now we keep it bare.
	grpcServer := grpc.NewServer()

	// RegisterNotificationServiceServer binds our struct to the generated interface.
	// The server now knows: "when a PlaceOrder RPC arrives, call s.SendNotification".
	foodv1.RegisterNotificationServiceServer(grpcServer, &server{})

	log.Printf("notification_service up on %s", addr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

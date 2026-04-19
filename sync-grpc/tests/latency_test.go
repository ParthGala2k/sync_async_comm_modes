//go:build integration

// Run with: go test -tags integration -v -count=1 ./tests/
// Requires: docker compose up --build (from sync-grpc/)
//
// Run three times for the three scenarios:
//   Scenario 1 — baseline:   SLOW_MODE=false FAIL_MODE=false (default)
//   Scenario 2 — slow:       SLOW_MODE=true  FAIL_MODE=false
//   Scenario 3 — fail:       SLOW_MODE=false FAIL_MODE=true
//   Scenario 4 — timeout:    SLOW_MODE=true  + INVENTORY_TIMEOUT_SEC=1 in order_service

package tests

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	foodv1 "lab/common/gen/food/v1"
)

const (
	orderServiceAddr = "localhost:50051"
	numRequests      = 30
)

func TestLatency(t *testing.T) {
	// Dial order_service. grpc.NewClient is lazy — no TCP yet.
	conn, err := grpc.NewClient(orderServiceAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	client := foodv1.NewOrderServiceClient(conn)

	latencies := make([]time.Duration, 0, numRequests)
	errors := 0

	for i := range numRequests {
		start := time.Now()
		resp, err := client.PlaceOrder(context.Background(), &foodv1.PlaceOrderRequest{
			StudentId: fmt.Sprintf("student-%03d", i+1),
			ItemId:    "burger-classic",
			Quantity:  1,
		})
		elapsed := time.Since(start)
		latencies = append(latencies, elapsed)

		switch {
		case err != nil:
			// Transport-level error (service down, timeout, etc.)
			t.Logf("req %02d  ERROR  %8v  %v", i+1, elapsed.Round(time.Millisecond), err)
			errors++
		case resp.Status == "failed":
			// Business failure (out of stock, inventory rejected, etc.)
			t.Logf("req %02d  FAIL   %8v  %s", i+1, elapsed.Round(time.Millisecond), resp.Message)
			errors++
		default:
			t.Logf("req %02d  OK     %8v  %s", i+1, elapsed.Round(time.Millisecond), resp.OrderId)
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	pct := func(p float64) time.Duration {
		return latencies[int(float64(len(latencies)-1)*p)].Round(time.Millisecond)
	}

	// Print a table suitable for pasting into the lab report.
	summary := fmt.Sprintf("\n"+
		"┌─────────────────────────────────┐\n"+
		"│        LATENCY SUMMARY          │\n"+
		"├─────────────────────────────────┤\n"+
		"│  Requests : %-20d│\n"+
		"│  Errors   : %-20d│\n"+
		"│  Min      : %-20v│\n"+
		"│  P50      : %-20v│\n"+
		"│  P95      : %-20v│\n"+
		"│  P99      : %-20v│\n"+
		"│  Max      : %-20v│\n"+
		"└─────────────────────────────────┘",
		numRequests, errors,
		pct(0.00), pct(0.50), pct(0.95), pct(0.99), pct(1.00),
	)
	t.Log(summary)
}

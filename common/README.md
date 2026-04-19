# common/

Shared contracts and utilities used by all three communication pattern implementations.

## What lives here

| Path | Purpose |
|---|---|
| `proto/food/v1/*.proto` | gRPC service definitions — the source of truth for Part A |
| `gen/food/v1/` | Generated Go code (run `make proto` to populate) |
| `models/order.go` | Domain structs used by Parts B and C (JSON over RabbitMQ/Kafka) |
| `ids/ids.go` | Short human-readable ID generation |

## Generating Go code from protos

### Prerequisites
Install `buf` (the modern protobuf compiler):
- **macOS/Linux:** `brew install bufbuild/buf/buf`
- **Windows:** `winget install bufbuild.buf`

Also install the Go protoc plugins (one-time):
```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

### Generate
From the repo root:
```bash
make proto
```

This runs `buf generate proto` from the `common/` directory and writes:
```
common/gen/food/v1/
  order.pb.go          ← PlaceOrderRequest, PlaceOrderResponse structs
  order_grpc.pb.go     ← OrderServiceServer interface + OrderServiceClient stub
  inventory.pb.go
  inventory_grpc.pb.go
  notification.pb.go
  notification_grpc.pb.go
```

Then update dependencies:
```bash
cd common && go mod tidy
```

## Why two sets of types?

The **proto-generated types** (`foodv1.PlaceOrderRequest`) are optimized for
wire transport in Part A — binary serialized, versioned, fast.

The **domain model types** (`models.Order`) are plain Go structs used in Parts B
and C where messages travel as JSON over RabbitMQ queues and Kafka topics.

In a production system you would map between them at the service boundary.
For this lab the mapping is direct and explicit — which is intentional so you
can see exactly what each layer does.

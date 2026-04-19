# Build context: repo root (set via docker-compose.yml)
# Stage 1: compile
FROM golang:1.24-alpine AS builder
WORKDIR /app

# Copy workspace + both modules that this binary depends on.
# We copy go files first so Docker can cache the dependency download layer
# separately from source changes.
COPY go.work go.work
RUN printf 'go 1.24.0\n\nuse (\n\t./common\n\t./sync-grpc\n)\n' > go.work

COPY common/go.mod common/go.sum common/
COPY sync-grpc/go.mod sync-grpc/

# Download deps before copying source (cache-friendly).
RUN cd common && go mod download
RUN cd sync-grpc && go mod download

# Now copy full source.
COPY common/ common/
COPY sync-grpc/ sync-grpc/

# CGO_ENABLED=0 produces a fully static binary — no C runtime needed.
# This is what lets us use a minimal Alpine image at runtime.
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/order_service ./sync-grpc/order_service

# Stage 2: runtime (tiny image, ~10MB total)
FROM alpine:3.19
COPY --from=builder /bin/order_service /order_service
EXPOSE 50051
ENTRYPOINT ["/order_service"]

FROM golang:1.24-alpine AS builder
WORKDIR /app

COPY go.work go.work
RUN printf 'go 1.24.0\n\nuse (\n\t./common\n\t./sync-grpc\n)\n' > go.work

COPY common/go.mod common/go.sum common/
COPY sync-grpc/go.mod sync-grpc/

RUN cd common && go mod download
RUN cd sync-grpc && go mod download

COPY common/ common/
COPY sync-grpc/ sync-grpc/

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/notification_service ./sync-grpc/notification_service

FROM alpine:3.19
COPY --from=builder /bin/notification_service /notification_service
EXPOSE 50053
ENTRYPOINT ["/notification_service"]

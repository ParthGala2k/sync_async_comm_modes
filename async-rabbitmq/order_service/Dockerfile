FROM golang:1.24-alpine AS builder
WORKDIR /app

COPY go.work go.work
# The root go.work lists all parts (sync-grpc, streaming-kafka, etc.) but only
# common/ and async-rabbitmq/ are copied here. Overwrite with a build-local
# workspace that only references what's present in this container.
RUN printf 'go 1.24.0\n\nuse (\n\t./common\n\t./async-rabbitmq\n)\n' > go.work

COPY common/go.mod common/go.sum common/
COPY async-rabbitmq/go.mod async-rabbitmq/

RUN cd common && go mod download
RUN cd async-rabbitmq && go mod download

COPY common/ common/
COPY async-rabbitmq/ async-rabbitmq/

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/order_service ./async-rabbitmq/order_service

FROM alpine:3.19
COPY --from=builder /bin/order_service /order_service
EXPOSE 8080
ENTRYPOINT ["/order_service"]

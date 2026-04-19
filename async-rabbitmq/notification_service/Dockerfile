FROM golang:1.24-alpine AS builder
WORKDIR /app

COPY go.work go.work
RUN printf 'go 1.24.0\n\nuse (\n\t./common\n\t./async-rabbitmq\n)\n' > go.work

COPY common/go.mod common/go.sum common/
COPY async-rabbitmq/go.mod async-rabbitmq/

RUN cd common && go mod download
RUN cd async-rabbitmq && go mod download

COPY common/ common/
COPY async-rabbitmq/ async-rabbitmq/

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/notification_service ./async-rabbitmq/notification_service

FROM alpine:3.19
COPY --from=builder /bin/notification_service /notification_service
ENTRYPOINT ["/notification_service"]

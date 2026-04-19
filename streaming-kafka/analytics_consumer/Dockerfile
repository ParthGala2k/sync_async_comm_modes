FROM golang:1.24-alpine AS builder
WORKDIR /app

COPY go.work go.work
RUN printf 'go 1.24.0\n\nuse (\n\t./common\n\t./streaming-kafka\n)\n' > go.work

COPY common/go.mod common/go.sum common/
COPY streaming-kafka/go.mod streaming-kafka/

RUN cd common && go mod download
RUN cd streaming-kafka && go mod download

COPY common/ common/
COPY streaming-kafka/ streaming-kafka/

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/analytics_consumer ./streaming-kafka/analytics_consumer

FROM alpine:3.19
COPY --from=builder /bin/analytics_consumer /analytics_consumer
ENTRYPOINT ["/analytics_consumer"]

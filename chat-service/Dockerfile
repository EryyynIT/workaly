FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY chat-service/go.mod chat-service/go.sum ./
RUN go mod download
COPY chat-service/ ./
RUN CGO_ENABLED=0 go build -trimpath -o /chat-service .
RUN CGO_ENABLED=0 GOSUMDB=off go install github.com/grpc-ecosystem/grpc-health-probe@v0.4.55
FROM alpine:3.22
WORKDIR /app
COPY --from=builder /chat-service .
COPY --from=builder /go/bin/grpc-health-probe /usr/local/bin/grpc_health_probe
USER 10001:10001
EXPOSE 50054
CMD ["./chat-service"]

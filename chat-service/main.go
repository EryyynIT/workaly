package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	chatpb "github.com/EryyynIT/workaly/chat-service/pb/chatpb"
	taskpb "github.com/EryyynIT/workaly/chat-service/pb/taskpb"
	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	if err := run(); err != nil {
		slog.Error("chat service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	for _, migration := range schema {
		if _, err := db.ExecContext(ctx, migration); err != nil {
			return err
		}
	}
	secret := []byte(os.Getenv("CHAT_CURSOR_SECRET"))
	if len(secret) < 32 {
		return errors.New("CHAT_CURSOR_SECRET must contain at least 32 bytes")
	}
	taskConn, err := grpc.NewClient(envOr("TASK_SERVICE_ADDR", "127.0.0.1:50053"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer taskConn.Close()
	listener, err := net.Listen("tcp", envOr("GRPC_ADDR", "127.0.0.1:50054"))
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(server, healthServer)
	healthServer.SetServingStatus("chat.ChatService", healthpb.HealthCheckResponse_SERVING)
	chatpb.RegisterChatServiceServer(server, &chatServer{db: db, task: taskpb.NewTaskServiceClient(taskConn), cursorSecret: secret})
	go func() { <-ctx.Done(); server.GracefulStop() }()
	return server.Serve(listener)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func sign(secret []byte, body string) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(body))
	return base64.RawURLEncoding.EncodeToString([]byte(body)) + "." + hex.EncodeToString(mac.Sum(nil))
}
func verify(secret []byte, token string) (string, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return "", false
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", false
	}
	sig, err := hex.DecodeString(parts[1])
	if err != nil {
		return "", false
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(body)
	return string(body), hmac.Equal(sig, mac.Sum(nil))
}

type chatServer struct {
	chatpb.UnimplementedChatServiceServer
	db           *sql.DB
	task         taskpb.TaskServiceClient
	cursorSecret []byte
}

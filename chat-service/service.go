package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	chatpb "github.com/EryyynIT/workaly/chat-service/pb/chatpb"
	taskpb "github.com/EryyynIT/workaly/chat-service/pb/taskpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *chatServer) OpenTaskConversation(ctx context.Context, req *chatpb.OpenTaskConversationRequest) (*chatpb.Conversation, error) {
	access, err := s.task.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: req.ActorUserId, DealId: req.DealId, Initiate: true})
	if err != nil {
		return nil, err
	}
	var id string
	err = s.db.QueryRowContext(ctx, `INSERT INTO conversations(domain, resource_id) VALUES ('task', $1) ON CONFLICT(domain, resource_id) DO UPDATE SET resource_id=EXCLUDED.resource_id RETURNING id`, req.DealId).Scan(&id)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	// Recheck after local creation: the Task state may have changed after
	// initiation committed (for example, terms_pending was declined).
	access, err = s.task.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: req.ActorUserId, DealId: req.DealId})
	if err != nil {
		return nil, err
	}
	return &chatpb.Conversation{Id: id, DealId: req.DealId, CanSend: access.CanSend}, nil
}
func (s *chatServer) GetConversation(ctx context.Context, req *chatpb.GetConversationRequest) (*chatpb.Conversation, error) {
	dealID, access, err := s.authorize(ctx, req.ActorUserId, req.ConversationId)
	if err != nil {
		return nil, err
	}
	return &chatpb.Conversation{Id: req.ConversationId, DealId: dealID, CanSend: access.CanSend}, nil
}

func (s *chatServer) authorize(ctx context.Context, actor, conversation string) (string, *taskpb.DealCommunicationAccess, error) {
	var dealID string
	if err := s.db.QueryRowContext(ctx, `SELECT resource_id FROM conversations WHERE id=$1 AND domain='task'`, conversation).Scan(&dealID); err != nil {
		if err == sql.ErrNoRows {
			return "", nil, status.Error(codes.NotFound, "conversation not found")
		}
		return "", nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	access, err := s.task.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: actor, DealId: dealID})
	if err != nil {
		return "", nil, err
	}
	if !access.CanRead {
		return "", nil, status.Error(codes.FailedPrecondition, "conversation is read-only")
	}
	return dealID, access, nil
}
func (s *chatServer) SendMessage(ctx context.Context, req *chatpb.SendMessageRequest) (*chatpb.Message, error) {
	if !utf8.ValidString(req.Text) || req.Text == "" || utf8.RuneCountInString(req.Text) > 4000 {
		return nil, status.Error(codes.InvalidArgument, "text must contain 1..4000 valid Unicode code points")
	}
	if len(req.IdempotencyKey) < 1 || len(req.IdempotencyKey) > 128 {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key must contain 1..128 bytes")
	}
	_, access, err := s.authorize(ctx, req.ActorUserId, req.ConversationId)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256([]byte(req.Text))
	digest := hex.EncodeToString(hash[:])
	// A retry of an already-stored send is not a new send: return the
	// original result even if the deal has become read-only meanwhile.
	var existing chatpb.Message
	var existingAt time.Time
	err = s.db.QueryRowContext(ctx, `SELECT id,body,created_at FROM messages WHERE conversation_id=$1 AND author_user_id=$2 AND idempotency_key=$3`, req.ConversationId, req.ActorUserId, req.IdempotencyKey).Scan(&existing.Id, &existing.Text, &existingAt)
	if err == nil {
		old := sha256.Sum256([]byte(existing.Text))
		if hex.EncodeToString(old[:]) != digest {
			return nil, status.Error(codes.AlreadyExists, "idempotency_key was used with different content")
		}
		existing.ConversationId = req.ConversationId
		existing.AuthorUserId = req.ActorUserId
		existing.CreatedAt = timestamppb.New(existingAt)
		return &existing, nil
	}
	if err != sql.ErrNoRows {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	if !access.CanSend {
		return nil, status.Error(codes.FailedPrecondition, "conversation is read-only")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	defer tx.Rollback()
	var m chatpb.Message
	var createdAt time.Time
	err = tx.QueryRowContext(ctx, `INSERT INTO messages(conversation_id,author_user_id,idempotency_key,body) VALUES($1,$2,$3,$4) ON CONFLICT(conversation_id,author_user_id,idempotency_key) DO NOTHING RETURNING id,created_at`, req.ConversationId, req.ActorUserId, req.IdempotencyKey, req.Text).Scan(&m.Id, &createdAt)
	if err == sql.ErrNoRows {
		if err = tx.QueryRowContext(ctx, `SELECT id,body,created_at FROM messages WHERE conversation_id=$1 AND author_user_id=$2 AND idempotency_key=$3`, req.ConversationId, req.ActorUserId, req.IdempotencyKey).Scan(&m.Id, &m.Text, &createdAt); err != nil {
			return nil, status.Error(codes.Unavailable, "chat storage unavailable")
		}
		old := sha256.Sum256([]byte(m.Text))
		if hex.EncodeToString(old[:]) != digest {
			return nil, status.Error(codes.AlreadyExists, "idempotency_key was used with different content")
		}
		m.ConversationId = req.ConversationId
		m.AuthorUserId = req.ActorUserId
		m.CreatedAt = timestamppb.New(createdAt)
		if err := tx.Commit(); err != nil {
			return nil, status.Error(codes.Unavailable, "chat storage unavailable")
		}
		return &m, nil
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	m.Text = req.Text
	m.ConversationId = req.ConversationId
	m.AuthorUserId = req.ActorUserId
	payload, _ := json.Marshal(map[string]string{"message_id": m.Id, "conversation_id": m.ConversationId, "author_user_id": m.AuthorUserId})
	if _, err = tx.ExecContext(ctx, `INSERT INTO outbox(event_type,aggregate_id,payload) VALUES('chat.message.created',$1,$2)`, m.ConversationId, string(payload)); err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	if err = tx.Commit(); err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	m.CreatedAt = timestamppb.New(createdAt)
	return &m, nil
}
func (s *chatServer) ListMessages(ctx context.Context, req *chatpb.ListMessagesRequest) (*chatpb.ListMessagesResponse, error) {
	if _, _, err := s.authorize(ctx, req.ActorUserId, req.ConversationId); err != nil {
		return nil, err
	}
	size := req.PageSize
	if size == 0 {
		size = 50
	}
	if size < 1 || size > 100 {
		return nil, status.Error(codes.InvalidArgument, "page_size must be 1..100")
	}
	var cursorAt time.Time
	var cursorID string
	if req.PageToken != "" {
		var err error
		cursorAt, cursorID, err = decodePageToken(s.cursorSecret, req.PageToken, req.ConversationId)
		if err != nil {
			return nil, err
		}
	}
	query := `SELECT id,author_user_id,body,created_at FROM messages WHERE conversation_id=$1`
	args := []any{req.ConversationId}
	if req.PageToken != "" {
		query += ` AND (created_at,id)<($2,$3)`
		args = append(args, cursorAt, cursorID)
	}
	query += fmt.Sprintf(` ORDER BY created_at DESC,id DESC LIMIT $%d`, len(args)+1)
	args = append(args, size+1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	defer rows.Close()
	out := &chatpb.ListMessagesResponse{Messages: []*chatpb.Message{}}
	for rows.Next() {
		m := &chatpb.Message{ConversationId: req.ConversationId}
		var at time.Time
		if err := rows.Scan(&m.Id, &m.AuthorUserId, &m.Text, &at); err != nil {
			return nil, status.Error(codes.Unavailable, "chat storage unavailable")
		}
		m.CreatedAt = timestamppb.New(at)
		out.Messages = append(out.Messages, m)
	}
	if err := rows.Err(); err != nil {
		return nil, status.Error(codes.Unavailable, "chat storage unavailable")
	}
	if len(out.Messages) > int(size) {
		out.Messages = out.Messages[:size]
		last := out.Messages[len(out.Messages)-1]
		out.NextPageToken = sign(s.cursorSecret, req.ConversationId+"|"+last.CreatedAt.AsTime().UTC().Format(time.RFC3339Nano)+"|"+last.Id)
	}
	return out, nil
}

func decodePageToken(secret []byte, token, conversationID string) (time.Time, string, error) {
	body, ok := verify(secret, token)
	if !ok {
		return time.Time{}, "", status.Error(codes.InvalidArgument, "invalid page_token")
	}
	parts := strings.Split(body, "|")
	if len(parts) != 3 || parts[0] != conversationID {
		return time.Time{}, "", status.Error(codes.InvalidArgument, "invalid page_token")
	}
	createdAt, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil || !validUUID(parts[2]) {
		return time.Time{}, "", status.Error(codes.InvalidArgument, "invalid page_token")
	}
	return createdAt, parts[2], nil
}

func validUUID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
				return false
			}
		}
	}
	return true
}

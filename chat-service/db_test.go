package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	chatpb "github.com/EryyynIT/workaly/chat-service/pb/chatpb"
	taskpb "github.com/EryyynIT/workaly/chat-service/pb/taskpb"
	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type allowTask struct{ taskpb.TaskServiceClient }

func (allowTask) AuthorizeDealCommunication(_ context.Context, req *taskpb.AuthorizeDealCommunicationRequest, _ ...grpc.CallOption) (*taskpb.DealCommunicationAccess, error) {
	return &taskpb.DealCommunicationAccess{DealId: req.DealId, CanRead: true, CanSend: true}, nil
}

type switchableTask struct {
	taskpb.TaskServiceClient
	mu      sync.RWMutex
	canRead bool
	canSend bool
}

func (s *switchableTask) AuthorizeDealCommunication(_ context.Context, req *taskpb.AuthorizeDealCommunicationRequest, _ ...grpc.CallOption) (*taskpb.DealCommunicationAccess, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &taskpb.DealCommunicationAccess{DealId: req.DealId, CanRead: s.canRead, CanSend: s.canSend}, nil
}

func (s *switchableTask) setAccess(canRead, canSend bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.canRead, s.canSend = canRead, canSend
}

func TestMessagePersistenceAndOutboxAtomicity(t *testing.T) {
	url := os.Getenv("CHAT_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CHAT_TEST_DATABASE_URL is not configured")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(20)
	ctx := context.Background()
	for _, migration := range schema {
		if _, err := db.ExecContext(ctx, migration); err != nil {
			t.Fatal(err)
		}
	}
	conversation := createTestConversation(t, db)
	svc := &chatServer{db: db, task: allowTask{}, cursorSecret: []byte("01234567890123456789012345678901")}
	actor := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e6f"
	req := func(key, text string) *chatpb.SendMessageRequest {
		return &chatpb.SendMessageRequest{ActorUserId: actor, ConversationId: conversation, IdempotencyKey: key, Text: text}
	}

	first, err := svc.SendMessage(ctx, req("same-key", "hello"))
	if err != nil {
		t.Fatal(err)
	}
	assertCounts(t, db, conversation, 1, 1)
	retry, err := svc.SendMessage(ctx, req("same-key", "hello"))
	if err != nil {
		t.Fatal(err)
	}
	if retry.Id != first.Id || !retry.CreatedAt.AsTime().Equal(first.CreatedAt.AsTime()) {
		t.Fatalf("retry changed original result: first=%+v retry=%+v", first, retry)
	}
	assertCounts(t, db, conversation, 1, 1)
	if _, err := svc.SendMessage(ctx, req("same-key", "different")); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("different payload error=%v", err)
	}
	assertCounts(t, db, conversation, 1, 1)

	// Force outbox insertion to fail only for this conversation; the message
	// insert must roll back with the transaction.
	suffix := strings.ReplaceAll(conversation, "-", "")[:20]
	trigger := fmt.Sprintf("chat_test_fail_outbox_%s", suffix)
	fn := trigger + "_fn"
	if _, err := db.ExecContext(ctx, `CREATE FUNCTION `+fn+`() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN IF NEW.aggregate_id = '`+conversation+`'::uuid THEN RAISE EXCEPTION 'test outbox failure'; END IF; RETURN NEW; END $f$`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER `+trigger+` BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION `+fn+`()`); err != nil {
		t.Fatal(err)
	}
	_, sendErr := svc.SendMessage(ctx, req("rollback-key", "must rollback"))
	if status.Code(sendErr) != codes.Unavailable {
		t.Fatalf("outbox failure=%v", sendErr)
	}
	if _, err := db.ExecContext(ctx, `DROP TRIGGER `+trigger+` ON outbox`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `DROP FUNCTION `+fn+`() CASCADE`); err != nil {
		t.Fatal(err)
	}
	assertCounts(t, db, conversation, 1, 1)

	// Simultaneous identical requests converge on one row and one event.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	ids := make(chan string, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, e := svc.SendMessage(ctx, req("concurrent-key", "parallel"))
			if e != nil {
				errs <- e
				return
			}
			ids <- m.Id
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Errorf("concurrent send: %v", e)
	}
	close(ids)
	var want string
	for id := range ids {
		if want == "" {
			want = id
		} else if want != id {
			t.Errorf("concurrent sends returned distinct IDs %s and %s", want, id)
		}
	}
	assertCounts(t, db, conversation, 2, 2)

	// Page history with a deterministic timestamp tie; cursor is opaque and
	// pagination must return every row once in descending (created_at, id).
	if _, err := db.ExecContext(ctx, `UPDATE messages SET created_at='2026-11-02T00:00:00Z' WHERE conversation_id=$1`, conversation); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := svc.SendMessage(ctx, req(fmt.Sprintf("page-%d", i), fmt.Sprintf("page %d", i))); err != nil {
			t.Fatal(err)
		}
	}
	var expected []string
	rows, err := db.QueryContext(ctx, `SELECT id FROM messages WHERE conversation_id=$1 ORDER BY created_at DESC,id DESC`, conversation)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		expected = append(expected, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	actual := make([]string, 0, len(expected))
	token := ""
	for {
		page, err := svc.ListMessages(ctx, &chatpb.ListMessagesRequest{ActorUserId: actor, ConversationId: conversation, PageSize: 2, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		if page.NextPageToken != "" && page.NextPageToken == token {
			t.Fatal("cursor did not advance")
		}
		for _, message := range page.Messages {
			actual = append(actual, message.Id)
		}
		token = page.NextPageToken
		if token == "" {
			break
		}
	}
	if len(actual) != len(expected) {
		t.Fatalf("history rows=%d expected=%d", len(actual), len(expected))
	}
	for i := range expected {
		if expected[i] != actual[i] {
			t.Fatalf("history order mismatch at %d: got %v want %v", i, actual, expected)
		}
	}
	if _, err := svc.ListMessages(ctx, &chatpb.ListMessagesRequest{ActorUserId: actor, ConversationId: conversation, PageSize: 2, PageToken: sign(svc.cursorSecret, "another-conversation|2026-11-02T00:00:00Z|"+actual[0])}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("foreign cursor error=%v", err)
	}
	if _, err := svc.ListMessages(ctx, &chatpb.ListMessagesRequest{ActorUserId: actor, ConversationId: conversation, PageSize: 101}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized page error=%v", err)
	}
	// Measure the DB-backed SendMessage method through commit. This is a
	// local microbenchmark with real PostgreSQL and outbox, but authorization
	// is a deterministic in-process Task stub (not full HTTP/gRPC E2E latency).
	latencies := make([]time.Duration, 300)
	for i := range latencies {
		started := time.Now()
		if _, err := svc.SendMessage(ctx, req(fmt.Sprintf("slo-%d", i), "measured message")); err != nil {
			t.Fatal(err)
		}
		latencies[i] = time.Since(started)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	t.Logf("Chat save latency: PostgreSQL real, Task auth stub, sequential 300 writes; p95=%s p99=%s", latencies[(len(latencies)*95+99)/100-1], latencies[(len(latencies)*99+99)/100-1])

	// Ensure outbox payload is metadata-only (message body is private Chat data).
	var payload string
	if err := db.QueryRowContext(ctx, `SELECT payload::text FROM outbox WHERE aggregate_id=$1 LIMIT 1`, conversation).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payload, "hello") {
		t.Fatalf("outbox leaked message text: %s", payload)
	}
}

func TestSendMessageRetryAfterTerminalTransition(t *testing.T) {
	url := os.Getenv("CHAT_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CHAT_TEST_DATABASE_URL is not configured")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, migration := range schema {
		if _, err := db.ExecContext(ctx, migration); err != nil {
			t.Fatal(err)
		}
	}
	conversation := createTestConversation(t, db)
	task := &switchableTask{canRead: true, canSend: true}
	svc := &chatServer{db: db, task: task, cursorSecret: []byte("01234567890123456789012345678901")}
	actor := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e6f"
	req := func(key, text string) *chatpb.SendMessageRequest {
		return &chatpb.SendMessageRequest{ActorUserId: actor, ConversationId: conversation, IdempotencyKey: key, Text: text}
	}

	first, err := svc.SendMessage(ctx, req("terminal-key", "final"))
	if err != nil {
		t.Fatal(err)
	}
	assertCounts(t, db, conversation, 1, 1)

	// The deal reached a terminal state after the authorized send committed.
	task.setAccess(true, false)
	retry, err := svc.SendMessage(ctx, req("terminal-key", "final"))
	if err != nil {
		t.Fatal(err)
	}
	if retry.Id != first.Id || retry.Text != first.Text || retry.ConversationId != first.ConversationId || retry.AuthorUserId != first.AuthorUserId || !retry.CreatedAt.AsTime().Equal(first.CreatedAt.AsTime()) {
		t.Fatalf("retry changed original result: first=%+v retry=%+v", first, retry)
	}
	assertCounts(t, db, conversation, 1, 1)
	if _, err := svc.SendMessage(ctx, req("terminal-key", "different")); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("different payload after terminal transition error=%v, want AlreadyExists", err)
	}
	if _, err := svc.SendMessage(ctx, req("new-key", "final")); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("new send after terminal transition error=%v, want FailedPrecondition", err)
	}
	assertCounts(t, db, conversation, 1, 1)

	conversationState, err := svc.GetConversation(ctx, &chatpb.GetConversationRequest{ActorUserId: actor, ConversationId: conversation})
	if err != nil || conversationState.CanSend {
		t.Fatalf("conversation after terminal transition = %+v, %v; want CanSend=false", conversationState, err)
	}
	history, err := svc.ListMessages(ctx, &chatpb.ListMessagesRequest{ActorUserId: actor, ConversationId: conversation, PageSize: 50})
	if err != nil || len(history.Messages) != 1 || history.Messages[0].Id != first.Id {
		t.Fatalf("history after terminal transition = %+v, %v; want original message only", history, err)
	}
}

func createTestConversation(t *testing.T, db *sql.DB) string {
	t.Helper()
	var id string
	if err := db.QueryRow(`INSERT INTO conversations(domain,resource_id) VALUES('task',gen_random_uuid()) RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM outbox WHERE aggregate_id=$1`, id)
		_, _ = db.Exec(`DELETE FROM messages WHERE conversation_id=$1`, id)
		_, _ = db.Exec(`DELETE FROM conversations WHERE id=$1`, id)
	})
	return id
}
func assertCounts(t *testing.T, db *sql.DB, conversation string, messages, outbox int) {
	t.Helper()
	var m, o int
	if err := db.QueryRow(`SELECT count(*) FROM messages WHERE conversation_id=$1`, conversation).Scan(&m); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM outbox WHERE aggregate_id=$1`, conversation).Scan(&o); err != nil {
		t.Fatal(err)
	}
	if m != messages || o != outbox {
		t.Fatalf("database state messages=%d outbox=%d, want %d/%d", m, o, messages, outbox)
	}
}

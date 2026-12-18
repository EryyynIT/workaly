package main

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	taskpb "github.com/EryyynIT/workaly/task-service/pb/taskpb"
	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthorizeDealCommunicationLinearizesWithTerminalTransition(t *testing.T) {
	url := os.Getenv("TASK_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TASK_TEST_DATABASE_URL is not configured")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, migration := range migrations {
		if _, err := db.ExecContext(ctx, migration); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("authorization waits for uncommitted terminal transition and denies sending", func(t *testing.T) {
		svc := &taskService{db: db}
		dealID, orderID, customer, cleanup := createCommunicationTestDeal(t, db, "in_progress")
		defer cleanup()
		transitionTx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = transitionTx.Rollback() }()
		if _, err := transitionTx.ExecContext(ctx, `UPDATE deals SET status='cancelled' WHERE id=$1`, dealID); err != nil {
			t.Fatal(err)
		}
		if _, err := transitionTx.ExecContext(ctx, `UPDATE orders SET status='cancelled' WHERE id=$1`, orderID); err != nil {
			t.Fatal(err)
		}
		authorized := make(chan *taskpb.DealCommunicationAccess, 1)
		started := make(chan struct{})
		failures := make(chan error, 1)
		go func() {
			close(started)
			access, err := svc.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: customer, DealId: dealID})
			if err != nil {
				failures <- err
				return
			}
			authorized <- access
		}()
		<-started
		waitForDealLockWaiter(t, db)
		select {
		case err := <-failures:
			t.Fatalf("authorization completed before terminal commit: %v", err)
		case access := <-authorized:
			t.Fatalf("authorization completed before terminal commit: %+v", access)
		default:
		}
		if err := transitionTx.Commit(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-failures:
			t.Fatalf("authorization failed: %v", err)
		case access := <-authorized:
			if !access.CanRead || access.CanSend {
				t.Fatalf("access after terminal transition = %+v, want CanRead=true CanSend=false", access)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("authorization remained blocked after terminal commit")
		}
	})
}

func waitForDealLockWaiter(t *testing.T, db *sql.DB) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		err := db.QueryRow(`SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> pg_backend_pid()
			  AND wait_event_type = 'Lock'
			  AND query ILIKE '%FROM deals%FOR UPDATE%'`).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("authorization did not block on the deal row lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAuthorizeDealCommunicationStatusMatrix(t *testing.T) {
	url := os.Getenv("TASK_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TASK_TEST_DATABASE_URL is not configured")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, migration := range migrations {
		if _, err := db.ExecContext(ctx, migration); err != nil {
			t.Fatal(err)
		}
	}
	svc := &taskService{db: db}
	cases := []struct {
		status  string
		canSend bool
	}{
		{"terms_pending", true},
		{"in_progress", true},
		{"submitted", true},
		{"revision_requested", true},
		{"completed", false},
		{"cancelled", false},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			dealID, _, customer, cleanup := createCommunicationTestDeal(t, db, tc.status)
			defer cleanup()
			access, err := svc.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: customer, DealId: dealID})
			if err != nil {
				t.Fatal(err)
			}
			if !access.CanRead || access.CanSend != tc.canSend {
				t.Fatalf("access = %+v, want CanRead=true CanSend=%v", access, tc.canSend)
			}
		})
	}
}

func TestAuthorizeDealCommunicationRejectsChangedParticipants(t *testing.T) {
	url := os.Getenv("TASK_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TASK_TEST_DATABASE_URL is not configured")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, migration := range migrations {
		if _, err := db.ExecContext(ctx, migration); err != nil {
			t.Fatal(err)
		}
	}
	dealID, _, customer, cleanup := createCommunicationTestDeal(t, db, "in_progress")
	defer cleanup()
	svc := &taskService{db: db}
	if _, err := svc.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: customer, DealId: dealID, Initiate: true}); err != nil {
		t.Fatal(err)
	}
	newPerformer := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e73"
	if _, err := db.ExecContext(ctx, `UPDATE deals SET executor_user_id=$2 WHERE id=$1`, dealID, newPerformer); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: customer, DealId: dealID, Initiate: true}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("re-initiate with changed participant error = %v, want FailedPrecondition", err)
	}
	if _, err := svc.AuthorizeDealCommunication(ctx, &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: customer, DealId: dealID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("authorization with changed participant error = %v, want FailedPrecondition", err)
	}
	var contextPerformer string
	if err := db.QueryRowContext(ctx, `SELECT performer_user_id FROM communication_contexts WHERE deal_id=$1`, dealID).Scan(&contextPerformer); err != nil || contextPerformer != "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e72" {
		t.Fatalf("stored context changed after failed initiation: performer=%q err=%v", contextPerformer, err)
	}
}

func TestAuthorizeDealCommunicationRejectsUnrelatedActor(t *testing.T) {
	url := os.Getenv("TASK_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TASK_TEST_DATABASE_URL is not configured")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, migration := range migrations {
		if _, err := db.ExecContext(context.Background(), migration); err != nil {
			t.Fatal(err)
		}
	}
	dealID, _, _, cleanup := createCommunicationTestDeal(t, db, "in_progress")
	defer cleanup()
	svc := &taskService{db: db}
	_, err = svc.AuthorizeDealCommunication(context.Background(), &taskpb.AuthorizeDealCommunicationRequest{ActorUserId: "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e70", DealId: dealID})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unrelated actor error = %v, want NotFound", err)
	}
}

func createCommunicationTestDeal(t *testing.T, db *sql.DB, dealStatus string) (dealID, orderID, customer string, cleanup func()) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	customer = "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e71"
	executor := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e72"
	if err := tx.QueryRowContext(ctx, `INSERT INTO orders(author_user_id,title,description,budget_type,budget_amount,currency,status) VALUES($1,'test','test','fixed',1,'USD','published') RETURNING id`, customer).Scan(&orderID); err != nil {
		t.Fatal(err)
	}
	var proposalID string
	if err := tx.QueryRowContext(ctx, `INSERT INTO order_proposals(order_id,executor_user_id,message,proposed_amount,currency) VALUES($1,$2,'test',1,'USD') RETURNING id`, orderID, executor).Scan(&proposalID); err != nil {
		t.Fatal(err)
	}
	if dealStatus == "in_progress" {
		if _, err := tx.ExecContext(ctx, `UPDATE orders SET status='in_progress' WHERE id=$1`, orderID); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.QueryRowContext(ctx, `INSERT INTO deals(order_id,customer_user_id,executor_user_id,proposal_id,status,amount,currency) VALUES($1,$2,$3,$4,$5,1,'USD') RETURNING id`, orderID, customer, executor, proposalID, dealStatus).Scan(&dealID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	cleanup = func() {
		_, _ = db.ExecContext(ctx, `DELETE FROM orders WHERE id=$1`, orderID)
	}
	return dealID, orderID, customer, cleanup
}

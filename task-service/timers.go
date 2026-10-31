package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"
)

const (
	defaultAutoAcceptAfter = 72 * time.Hour
	defaultRevisionTimeout = 7 * 24 * time.Hour
	defaultTimerInterval   = time.Minute
	dealTimerBatchSize     = 100
)

type dealTimerConfig struct {
	autoAcceptAfter time.Duration
	revisionTimeout time.Duration
	interval        time.Duration
}

type dealTimerTransition int

const (
	noTimerTransition dealTimerTransition = iota
	autoAcceptTransition
	autoRevisionTransition
)

func loadDealTimerConfig(getenv func(string) string) (dealTimerConfig, error) {
	cfg := dealTimerConfig{
		autoAcceptAfter: defaultAutoAcceptAfter,
		revisionTimeout: defaultRevisionTimeout,
		interval:        defaultTimerInterval,
	}
	for _, entry := range []struct {
		name string
		dest *time.Duration
	}{
		{"TASK_AUTO_ACCEPT_AFTER", &cfg.autoAcceptAfter},
		{"TASK_REVISION_TIMEOUT", &cfg.revisionTimeout},
		{"TASK_TIMER_INTERVAL", &cfg.interval},
	} {
		value := getenv(entry.name)
		if value == "" {
			continue
		}
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			return dealTimerConfig{}, fmt.Errorf("%s must be a positive duration", entry.name)
		}
		*entry.dest = parsed
	}
	return cfg, nil
}

func startDealTimerWorker(ctx context.Context, db *sql.DB, cfg dealTimerConfig) {
	ticker := time.NewTicker(cfg.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if _, err := runDealTimerPass(ctx, db, now, cfg); err != nil && ctx.Err() == nil {
				slog.Error("deal timer pass failed", "error", err)
			}
		}
	}
}

func runDealTimerPass(ctx context.Context, db *sql.DB, now time.Time, cfg dealTimerConfig) (int, error) {
	rows, err := db.QueryContext(ctx, `SELECT d.id, d.order_id, d.status FROM deals d
		JOIN orders o ON o.id = d.order_id
		WHERE (d.status = 'submitted' AND o.status = 'submitted' AND d.submitted_at <= $1)
		   OR (d.status = 'revision_requested' AND o.status = 'in_progress' AND d.revision_requested_at <= $2)
		ORDER BY COALESCE(d.submitted_at, d.revision_requested_at), d.id
		LIMIT $3`, now.Add(-cfg.autoAcceptAfter), now.Add(-cfg.revisionTimeout), dealTimerBatchSize)
	if err != nil {
		return 0, mapDBError(err)
	}
	type dueDeal struct{ id, orderID, status string }
	var due []dueDeal
	for rows.Next() {
		var item dueDeal
		if err := rows.Scan(&item.id, &item.orderID, &item.status); err != nil {
			rows.Close()
			return 0, mapDBError(err)
		}
		due = append(due, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, mapDBError(err)
	}
	if err := rows.Close(); err != nil {
		return 0, mapDBError(err)
	}

	applied := 0
	for _, item := range due {
		changed, err := applyDealTimer(ctx, db, now, cfg, item.id, item.orderID, item.status)
		if err != nil {
			return applied, err
		}
		if changed {
			applied++
		}
	}
	return applied, nil
}

// Each manual action for these statuses locks the deal before its order (or
// only the deal). Keep this order to serialize timers without deadlocking them.
func applyDealTimer(ctx context.Context, db *sql.DB, now time.Time, cfg dealTimerConfig, dealID, orderID, candidateStatus string) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, mapDBError(err)
	}
	defer func() { _ = tx.Rollback() }()

	var status string
	var submittedAt, revisionRequestedAt sql.NullTime
	if err := tx.QueryRowContext(ctx, `SELECT status, submitted_at, revision_requested_at FROM deals
		WHERE id = $1 AND order_id = $2 FOR UPDATE`, dealID, orderID).
		Scan(&status, &submittedAt, &revisionRequestedAt); err != nil {
		return false, mapDBError(err)
	}
	if status != candidateStatus {
		return false, nil
	}
	var orderStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&orderStatus); err != nil {
		return false, mapDBError(err)
	}
	transition := selectDealTimerTransition(status, orderStatus, submittedAt, revisionRequestedAt, now, cfg)
	switch transition {
	case autoAcceptTransition:
		if err := execExactlyOne(ctx, tx, `UPDATE deals SET status = 'completed', decided_at = $2, version = version + 1
			WHERE id = $1 AND status = 'submitted' AND submitted_at <= $3`,
			dealID, now, now.Add(-cfg.autoAcceptAfter)); err != nil {
			return false, err
		}
		if err := execExactlyOne(ctx, tx, `UPDATE orders SET status = 'completed'
			WHERE id = $1 AND status = 'submitted'`, "auto-accepting the result", orderID); err != nil {
			return false, err
		}
	case autoRevisionTransition:
		if err := execExactlyOne(ctx, tx, `UPDATE deals SET status = 'in_progress',
			revision_requested_at = NULL, version = version + 1
			WHERE id = $1 AND status = 'revision_requested' AND revision_requested_at <= $2`,
			dealID, now.Add(-cfg.revisionTimeout)); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		// Commit may have reached PostgreSQL even when its acknowledgement was
		// lost. Confirm durable state; if it is still ambiguous, the next pass
		// rechecks the same CAS candidate safely.
		confirmed, confirmErr := dealTimerTransitionCommitted(ctx, db, dealID, orderID, transition)
		if confirmErr == nil && confirmed {
			return true, nil
		}
		return false, mapDBError(err)
	}
	return true, nil
}

func dealTimerTransitionCommitted(ctx context.Context, db *sql.DB, dealID, orderID string, transition dealTimerTransition) (bool, error) {
	var dealStatus, orderStatus string
	if err := db.QueryRowContext(ctx, `SELECT d.status, o.status FROM deals d
		JOIN orders o ON o.id = d.order_id WHERE d.id = $1 AND o.id = $2`, dealID, orderID).
		Scan(&dealStatus, &orderStatus); err != nil {
		return false, err
	}
	return isDealTimerTransitionCommitted(dealStatus, orderStatus, transition), nil
}

func isDealTimerTransitionCommitted(dealStatus, orderStatus string, transition dealTimerTransition) bool {
	switch transition {
	case autoAcceptTransition:
		return dealStatus == "completed" && orderStatus == "completed"
	case autoRevisionTransition:
		return dealStatus == "in_progress" && orderStatus == "in_progress"
	default:
		return false
	}
}

func selectDealTimerTransition(status, orderStatus string, submittedAt, revisionRequestedAt sql.NullTime, now time.Time, cfg dealTimerConfig) dealTimerTransition {
	if status == "submitted" && orderStatus == "submitted" && submittedAt.Valid && !submittedAt.Time.After(now.Add(-cfg.autoAcceptAfter)) {
		return autoAcceptTransition
	}
	if status == "revision_requested" && orderStatus == "in_progress" && revisionRequestedAt.Valid &&
		!revisionRequestedAt.Time.After(now.Add(-cfg.revisionTimeout)) {
		return autoRevisionTransition
	}
	return noTimerTransition
}

package main

import (
	"context"
	"database/sql"
	"errors"

	taskpb "github.com/EryyynIT/workaly/task-service/pb/taskpb"
)

func (s *taskService) ProposeDealTerms(ctx context.Context, req *taskpb.ProposeDealTermsRequest) (*taskpb.Deal, error) {
	if err := requireActor(req.ActorUserId); err != nil {
		return nil, err
	}
	if err := requireDealIDs(req.OrderId); err != nil {
		return nil, err
	}
	if req.Terms == nil {
		return nil, invalid("terms are required")
	}
	if err := validateTerms(req.Terms.Amount, req.Terms.Currency, req.Terms.Deadline, req.Terms.RevisionsIncluded, req.Terms.AcceptanceCriteria); err != nil {
		return nil, err
	}
	if err := validateDealReason(req.Message, false); err != nil {
		return nil, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, mapDBError(err)
	}
	defer func() { _ = tx.Rollback() }()
	dealID, current, _, err := lockDealAndSide(ctx, tx, req.OrderId, req.ActorUserId)
	if err != nil {
		return nil, err
	}
	if current != "in_progress" && current != "revision_requested" {
		return nil, precondition("deal must be in_progress or revision_requested to change terms")
	}
	if req.ExpectedDealVersion < 1 {
		return nil, invalid("expected_deal_version must be positive")
	}
	var version int64
	if err := tx.QueryRowContext(ctx, `SELECT version FROM deals WHERE id = $1`, dealID).Scan(&version); err != nil {
		return nil, mapDBError(err)
	}
	if req.ExpectedDealVersion != version {
		return nil, precondition("deal changed since you last read it (current version %d, sent %d)", version, req.ExpectedDealVersion)
	}
	var pending bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM deal_terms_revisions WHERE deal_id = $1 AND status = 'pending')`, dealID).Scan(&pending); err != nil {
		return nil, mapDBError(err)
	}
	if pending {
		return nil, precondition("a terms proposal is already pending")
	}
	var used int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM deal_submissions WHERE deal_id = $1 AND revision_reason IS NOT NULL`, dealID).Scan(&used); err != nil {
		return nil, mapDBError(err)
	}
	if int(req.Terms.RevisionsIncluded) < used {
		return nil, precondition("revisions_included cannot be less than revisions already used (%d)", used)
	}
	var currentTerms int32
	if err := tx.QueryRowContext(ctx, `SELECT revisions_included FROM deals WHERE id = $1`, dealID).Scan(&currentTerms); err != nil {
		return nil, mapDBError(err)
	}
	if int(currentTerms) < used {
		return nil, precondition("current revision budget is below revisions already used (%d)", used)
	}
	var nextVersion int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) + 1 FROM deal_terms_revisions WHERE deal_id = $1`, dealID).Scan(&nextVersion); err != nil {
		return nil, mapDBError(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO deal_terms_revisions
		(deal_id, version, amount, currency, deadline, revisions_included, acceptance_criteria,
		 proposed_by_user_id, status, message)
		VALUES ($1, $2, $3::numeric, $4::char(3), NULLIF($5, '')::date, $6, NULLIF($7, ''), $8, 'pending', NULLIF($9, ''))`,
		dealID, nextVersion, req.Terms.Amount, req.Terms.Currency, req.Terms.Deadline,
		req.Terms.RevisionsIncluded, req.Terms.AcceptanceCriteria, req.ActorUserId, req.Message); err != nil {
		return nil, mapDBError(err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE deals SET version = version + 1 WHERE id = $1 AND version = $2`, dealID, version)
	if err != nil {
		return nil, mapDBError(err)
	}
	if rows, err := result.RowsAffected(); err != nil {
		return nil, mapDBError(err)
	} else if rows != 1 {
		return nil, precondition("deal changed concurrently; reload and retry")
	}
	deal, err := scanDeal(tx.QueryRowContext(ctx, `SELECT `+dealColumns+` FROM deals WHERE id = $1`, dealID))
	if err != nil {
		return nil, mapDBError(err)
	}
	if err := loadDealTermsRevisions(ctx, tx, &deal.deal); err != nil {
		return nil, err
	}
	if err := loadSubmissions(ctx, tx, &deal.deal); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, mapDBError(err)
	}
	return &deal.deal, nil
}

func (s *taskService) AcceptDealTerms(ctx context.Context, req *taskpb.ResolveDealTermsRequest) (*taskpb.Deal, error) {
	return s.resolveDealTerms(ctx, req, "accepted")
}

func (s *taskService) RejectDealTerms(ctx context.Context, req *taskpb.ResolveDealTermsRequest) (*taskpb.Deal, error) {
	return s.resolveDealTerms(ctx, req, "declined")
}

func (s *taskService) WithdrawDealTerms(ctx context.Context, req *taskpb.ResolveDealTermsRequest) (*taskpb.Deal, error) {
	return s.resolveDealTerms(ctx, req, "withdrawn")
}

func (s *taskService) resolveDealTerms(ctx context.Context, req *taskpb.ResolveDealTermsRequest, action string) (*taskpb.Deal, error) {
	if err := requireActor(req.ActorUserId); err != nil {
		return nil, err
	}
	if err := requireDealIDs(req.OrderId); err != nil {
		return nil, err
	}
	if req.RevisionVersion < 2 {
		return nil, invalid("revision_version must be at least 2")
	}
	if action == "declined" {
		if err := validateDealReason(req.Reason, false); err != nil {
			return nil, err
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, mapDBError(err)
	}
	defer func() { _ = tx.Rollback() }()
	dealID, current, side, err := lockDealAndSide(ctx, tx, req.OrderId, req.ActorUserId)
	if err != nil {
		return nil, err
	}
	if current != "in_progress" && current != "revision_requested" {
		return nil, precondition("deal is not open for resolving terms")
	}
	var amount, currency string
	var deadline, criteria, message, proposer string
	var revisions int32
	err = tx.QueryRowContext(ctx, `SELECT proposed_by_user_id, amount::text, currency, to_char(deadline, 'YYYY-MM-DD'),
		revisions_included, COALESCE(acceptance_criteria, ''), COALESCE(message, '')
		FROM deal_terms_revisions WHERE deal_id = $1 AND version = $2 AND status = 'pending' FOR UPDATE`, dealID, req.RevisionVersion).
		Scan(&proposer, &amount, &currency, &deadline, &revisions, &criteria, &message)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, precondition("terms proposal is no longer pending")
	}
	if err != nil {
		return nil, mapDBError(err)
	}
	if (action == "withdrawn" && proposer != req.ActorUserId) ||
		(action != "withdrawn" && proposer == req.ActorUserId) {
		return nil, notFound()
	}
	if side != "customer" && side != "executor" {
		return nil, notFound()
	}
	if action == "accepted" {
		var used int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM deal_submissions WHERE deal_id = $1 AND revision_reason IS NOT NULL`, dealID).Scan(&used); err != nil {
			return nil, mapDBError(err)
		}
		var currentTerms int32
		if err := tx.QueryRowContext(ctx, `SELECT revisions_included FROM deals WHERE id = $1`, dealID).Scan(&currentTerms); err != nil {
			return nil, mapDBError(err)
		}
		if int(currentTerms) < used {
			return nil, precondition("current revision budget is below revisions already used (%d)", used)
		}
		if int(revisions) < used {
			return nil, precondition("revisions_included cannot be less than revisions already used (%d)", used)
		}
		if err := execExactlyOne(ctx, tx, `UPDATE deals SET amount = $2::numeric, currency = $3::char(3),
			deadline = NULLIF($4, '')::date, revisions_included = $5, acceptance_criteria = NULLIF($6, ''),
			terms_version = $7 WHERE id = $1`, "applying accepted deal terms", dealID, amount, currency, deadline, revisions, criteria, req.RevisionVersion); err != nil {
			return nil, err
		}
	}
	response := req.Reason
	if action != "declined" {
		response = ""
	}
	if err := execExactlyOne(ctx, tx, `UPDATE deal_terms_revisions SET status = $3, response_reason = NULLIF($4, ''), resolved_at = CURRENT_TIMESTAMP
		WHERE deal_id = $1 AND version = $2 AND status = 'pending'`, "resolving deal terms", dealID, req.RevisionVersion, action, response); err != nil {
		return nil, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE deals SET version = version + 1 WHERE id = $1`, dealID)
	if err != nil {
		return nil, mapDBError(err)
	}
	if rows, err := result.RowsAffected(); err != nil {
		return nil, mapDBError(err)
	} else if rows != 1 {
		return nil, precondition("deal changed concurrently; reload and retry")
	}
	deal, err := scanDeal(tx.QueryRowContext(ctx, `SELECT `+dealColumns+` FROM deals WHERE id = $1`, dealID))
	if err != nil {
		return nil, mapDBError(err)
	}
	if err := loadDealTermsRevisions(ctx, tx, &deal.deal); err != nil {
		return nil, err
	}
	if err := loadSubmissions(ctx, tx, &deal.deal); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, mapDBError(err)
	}
	return &deal.deal, nil
}

func lockDealAndSide(ctx context.Context, tx *sql.Tx, orderID, actor string) (dealID, status, side string, err error) {
	for _, candidate := range []struct{ column, side string }{{"customer_user_id", "customer"}, {"executor_user_id", "executor"}} {
		err = tx.QueryRowContext(ctx, `SELECT id, status FROM deals WHERE order_id = $1 AND `+candidate.column+` = $2 FOR UPDATE`, orderID, actor).Scan(&dealID, &status)
		if err == nil {
			return dealID, status, candidate.side, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", "", "", mapDBError(err)
		}
	}
	return "", "", "", notFound()
}

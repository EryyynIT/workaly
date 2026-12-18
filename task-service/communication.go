package main

import (
	"context"
	"database/sql"

	taskpb "github.com/EryyynIT/workaly/task-service/pb/taskpb"
)

func (s *taskService) AuthorizeDealCommunication(ctx context.Context, req *taskpb.AuthorizeDealCommunicationRequest) (*taskpb.DealCommunicationAccess, error) {
	if err := requireActor(req.ActorUserId); err != nil {
		return nil, err
	}
	if !validUUID(req.DealId) {
		return nil, invalid("deal_id must be a UUID")
	}

	if req.Initiate {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, mapDBError(err)
		}
		defer func() { _ = tx.Rollback() }()

		var orderID string
		err = tx.QueryRowContext(ctx, `SELECT order_id FROM deals WHERE id = $1`, req.DealId).Scan(&orderID)
		if err != nil {
			if err == sql.ErrNoRows {
				var customer, performer string
				contextErr := s.db.QueryRowContext(ctx, `SELECT customer_user_id, performer_user_id FROM communication_contexts WHERE deal_id = $1`, req.DealId).Scan(&customer, &performer)
				if contextErr == sql.ErrNoRows {
					return nil, notFound()
				}
				if contextErr != nil {
					return nil, mapDBError(contextErr)
				}
				if req.ActorUserId != customer && req.ActorUserId != performer {
					return nil, notFound()
				}
				return &taskpb.DealCommunicationAccess{DealId: req.DealId, CustomerUserId: customer, PerformerUserId: performer, CanRead: true, CanSend: false}, nil
			}
			return nil, mapDBError(err)
		}
		// Match decline's order-then-deal lock order. This serializes first
		// chat initiation with deletion of a terms_pending deal.
		var lockedOrder string
		if err := tx.QueryRowContext(ctx, `SELECT id FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&lockedOrder); err != nil {
			if err == sql.ErrNoRows {
				return nil, notFound()
			}
			return nil, mapDBError(err)
		}
		var customer, performer, dealStatus string
		err = tx.QueryRowContext(ctx, `SELECT customer_user_id, executor_user_id, status FROM deals WHERE id = $1 FOR UPDATE`, req.DealId).Scan(&customer, &performer, &dealStatus)
		if err != nil {
			if err == sql.ErrNoRows {
				return nil, notFound()
			}
			return nil, mapDBError(err)
		}
		if req.ActorUserId != customer && req.ActorUserId != performer {
			return nil, notFound()
		}
		var contextDealID string
		err = tx.QueryRowContext(ctx, `INSERT INTO communication_contexts (deal_id, customer_user_id, performer_user_id)
			VALUES ($1, $2, $3)
			ON CONFLICT (deal_id) DO UPDATE SET deal_id = EXCLUDED.deal_id
			WHERE communication_contexts.customer_user_id = EXCLUDED.customer_user_id
			  AND communication_contexts.performer_user_id = EXCLUDED.performer_user_id
			RETURNING deal_id`, req.DealId, customer, performer).Scan(&contextDealID)
		if err == sql.ErrNoRows {
			return nil, precondition("communication participants do not match the deal")
		}
		if err != nil {
			return nil, mapDBError(err)
		}
		if err := tx.Commit(); err != nil {
			return nil, mapDBError(err)
		}
		return &taskpb.DealCommunicationAccess{DealId: req.DealId, CustomerUserId: customer, PerformerUserId: performer, CanRead: true, CanSend: dealStatus != "completed" && dealStatus != "cancelled"}, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, mapDBError(err)
	}
	defer func() { _ = tx.Rollback() }()
	var customer, performer, dealStatus string
	err = tx.QueryRowContext(ctx, `SELECT customer_user_id, executor_user_id, status FROM deals WHERE id = $1 FOR UPDATE`, req.DealId).Scan(&customer, &performer, &dealStatus)
	if err == sql.ErrNoRows {
		err = tx.QueryRowContext(ctx, `SELECT customer_user_id, performer_user_id FROM communication_contexts WHERE deal_id = $1`, req.DealId).Scan(&customer, &performer)
		if err == sql.ErrNoRows {
			return nil, notFound()
		}
		if err != nil {
			return nil, mapDBError(err)
		}
		if req.ActorUserId != customer && req.ActorUserId != performer {
			return nil, notFound()
		}
		return &taskpb.DealCommunicationAccess{DealId: req.DealId, CustomerUserId: customer, PerformerUserId: performer, CanRead: true, CanSend: false}, nil
	}
	if err != nil {
		return nil, mapDBError(err)
	}
	if req.ActorUserId != customer && req.ActorUserId != performer {
		return nil, notFound()
	}
	var contextCustomer, contextPerformer string
	contextErr := tx.QueryRowContext(ctx, `SELECT customer_user_id, performer_user_id FROM communication_contexts WHERE deal_id = $1`, req.DealId).Scan(&contextCustomer, &contextPerformer)
	if contextErr != nil && contextErr != sql.ErrNoRows {
		return nil, mapDBError(contextErr)
	}
	if contextErr == nil && (contextCustomer != customer || contextPerformer != performer) {
		return nil, precondition("communication participants do not match the deal")
	}
	access := &taskpb.DealCommunicationAccess{DealId: req.DealId, CustomerUserId: customer, PerformerUserId: performer, CanRead: true, CanSend: dealStatus != "completed" && dealStatus != "cancelled"}
	// Commit releases the deal-row lock. This successful response is the
	// send-authorization linearization point relative to terminal transitions.
	if err := tx.Commit(); err != nil {
		return nil, mapDBError(err)
	}
	return access, nil
}

package main

import (
	"context"
	"net/http"
	"strconv"

	taskpb "github.com/EryyynIT/workaly/auth-service/pb/taskpb"
	"github.com/gin-gonic/gin"
)

// The HTTP edge of the deal pipeline (S3.2). Selection terms arrive
// optional: an absent amount/currency pair means "the proposal's terms as
// they are", so the edge reads the proposal and forwards its values
// verbatim; the handshake decision itself is computed in PostgreSQL, never
// here. Validation of the terms lives in task-service; the edge only
// translates transport.

type selectProposalRequest struct {
	Amount             *string `json:"amount"`
	Currency           *string `json:"currency"`
	Deadline           *string `json:"deadline"`
	RevisionsIncluded  *int32  `json:"revisions_included"`
	AcceptanceCriteria *string `json:"acceptance_criteria"`
}

func (app *application) selectProposal(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	var req selectProposalRequest
	if err := bindJSON(c, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()

	var proposal *taskpb.OrderProposal
	if (req.Amount == nil) != (req.Currency == nil) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "amount and currency are required together with custom terms"})
		return
	}
	{
		// Default terms: the proposal as the executor offered it. The
		// proposals list is author-only, so the read doubles as the
		// ownership check of the path.
		pageToken := ""
		seenPageTokens := make(map[string]struct{})
		for {
			list, err := app.orders.ListOrderProposals(ctx, &taskpb.ListOrderProposalsRequest{
				ActorUserId: actor,
				OrderId:     c.Param("id"),
				PageSize:    50,
				PageToken:   pageToken,
			})
			if err != nil {
				app.writeOrderError(c, err)
				return
			}
			for _, p := range list.Proposals {
				if p.Id == c.Param("pid") {
					proposal = p
					break
				}
			}
			if proposal != nil || list.NextPageToken == "" {
				break
			}
			if _, repeated := seenPageTokens[list.NextPageToken]; repeated {
				c.JSON(http.StatusBadGateway, gin.H{"error": "order service returned an invalid page cursor"})
				return
			}
			seenPageTokens[list.NextPageToken] = struct{}{}
			pageToken = list.NextPageToken
		}
		if proposal == nil {
			// Same undisclosing 404 as every other missing or foreign
			// resource of the order.
			c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
			return
		}
	}

	amount, currency, deadline := proposal.ProposedAmount, proposal.Currency, proposal.ProposedDeadline
	var revisions int32
	criteria := ""
	if req.Amount != nil {
		amount = textOrEmpty(req.Amount)
	}
	if req.Currency != nil {
		currency = textOrEmpty(req.Currency)
	}
	if req.Deadline != nil {
		deadline = textOrEmpty(req.Deadline)
	}
	if req.RevisionsIncluded != nil {
		revisions = *req.RevisionsIncluded
	}
	if req.AcceptanceCriteria != nil {
		criteria = *req.AcceptanceCriteria
	}
	deal, err := app.orders.SelectProposal(ctx, &taskpb.SelectProposalRequest{
		ActorUserId:        actor,
		OrderId:            c.Param("id"),
		ProposalId:         c.Param("pid"),
		Amount:             amount,
		Currency:           currency,
		Deadline:           deadline,
		RevisionsIncluded:  revisions,
		AcceptanceCriteria: criteria,
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusCreated, dealJSON(deal))
}

// dealAction serves the deal calls without a request body. The RPC runs
// before the session check aborts only when the caller is authenticated.
func (app *application) dealAction(c *gin.Context, call func(context.Context, string) (*taskpb.Deal, error)) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := call(ctx, actor)
	if err != nil {
		if !c.IsAborted() {
			app.writeOrderError(c, err)
		}
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

func (app *application) confirmDealTerms(c *gin.Context) {
	app.dealAction(c, func(ctx context.Context, actor string) (*taskpb.Deal, error) {
		return app.orders.ConfirmDealTerms(ctx, &taskpb.ConfirmDealTermsRequest{
			ActorUserId: actor, OrderId: c.Param("id"),
		})
	})
}

func (app *application) declineDealTerms(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	// The decline reason is optional; an empty body is valid.
	reason, ok := bindReason(c)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := app.orders.DeclineDealTerms(ctx, &taskpb.DeclineDealTermsRequest{
		ActorUserId: actor,
		OrderId:     c.Param("id"),
		Reason:      reason,
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

type submitResultRequest struct {
	Result         string `json:"result"`
	IdempotencyKey string `json:"idempotency_key"`
}

func (app *application) submitDealResult(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	var req submitResultRequest
	if err := bindJSON(c, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	if req.IdempotencyKey == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "idempotency_key is required; reuse it when retrying the same submission"})
		return
	}
	deal, err := app.orders.SubmitResult(ctx, &taskpb.SubmitResultRequest{
		ActorUserId:    actor,
		OrderId:        c.Param("id"),
		Result:         req.Result,
		IdempotencyKey: req.IdempotencyKey,
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

func (app *application) acceptDealResult(c *gin.Context) {
	app.dealAction(c, func(ctx context.Context, actor string) (*taskpb.Deal, error) {
		return app.orders.AcceptResult(ctx, &taskpb.AcceptResultRequest{
			ActorUserId: actor, OrderId: c.Param("id"),
		})
	})
}

// reasonRequest carries the mandatory reason of revision and cancel calls.
type reasonRequest struct {
	Reason string `json:"reason"`
}

func (app *application) requestDealRevision(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	var req reasonRequest
	if err := bindJSON(c, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := app.orders.RequestRevision(ctx, &taskpb.RequestRevisionRequest{
		ActorUserId: actor,
		OrderId:     c.Param("id"),
		Reason:      req.Reason,
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

func (app *application) cancelDeal(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	var req reasonRequest
	if err := bindJSON(c, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := app.orders.CancelDeal(ctx, &taskpb.CancelDealRequest{
		ActorUserId: actor,
		OrderId:     c.Param("id"),
		Reason:      req.Reason,
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

type proposeDealTermsRequest struct {
	ExpectedDealVersion int64 `json:"expected_deal_version"`
	Terms               struct {
		Amount             *string `json:"amount"`
		Currency           *string `json:"currency"`
		Deadline           *string `json:"deadline"`
		RevisionsIncluded  *int32  `json:"revisions_included"`
		AcceptanceCriteria *string `json:"acceptance_criteria"`
	} `json:"terms"`
	Message string `json:"message"`
}

func (app *application) proposeDealTerms(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	var req proposeDealTermsRequest
	if err := bindJSON(c, &req); err != nil || req.Terms.Amount == nil || req.Terms.Currency == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := app.orders.ProposeDealTerms(ctx, &taskpb.ProposeDealTermsRequest{
		ActorUserId: actor, OrderId: c.Param("id"), ExpectedDealVersion: req.ExpectedDealVersion,
		Terms: &taskpb.DealTerms{Amount: *req.Terms.Amount, Currency: *req.Terms.Currency,
			Deadline: textOrEmpty(req.Terms.Deadline), RevisionsIncluded: valueOrZero(req.Terms.RevisionsIncluded),
			AcceptanceCriteria: textOrEmpty(req.Terms.AcceptanceCriteria)}, Message: req.Message,
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusCreated, dealJSON(deal))
}

func valueOrZero(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
}

func (app *application) resolveDealTerms(c *gin.Context, action string) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	version, err := strconv.ParseInt(c.Param("version"), 10, 64)
	if err != nil || version < 2 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "version must be an integer >= 2"})
		return
	}
	reason := ""
	if action == "reject" {
		var req reasonRequest
		if err := bindJSON(c, &req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
			return
		}
		reason = req.Reason
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	req := &taskpb.ResolveDealTermsRequest{ActorUserId: actor, OrderId: c.Param("id"), RevisionVersion: version, Reason: reason}
	var deal *taskpb.Deal
	switch action {
	case "accept":
		deal, err = app.orders.AcceptDealTerms(ctx, req)
	case "reject":
		deal, err = app.orders.RejectDealTerms(ctx, req)
	case "withdraw":
		deal, err = app.orders.WithdrawDealTerms(ctx, req)
	}
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

func (app *application) acceptDealTerms(c *gin.Context)   { app.resolveDealTerms(c, "accept") }
func (app *application) rejectDealTerms(c *gin.Context)   { app.resolveDealTerms(c, "reject") }
func (app *application) withdrawDealTerms(c *gin.Context) { app.resolveDealTerms(c, "withdraw") }

func (app *application) getDeal(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := app.orders.GetDeal(ctx, &taskpb.GetDealRequest{
		ActorUserId: actor,
		OrderId:     c.Param("id"),
	})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	c.JSON(http.StatusOK, dealJSON(deal))
}

// dealView is the HTTP representation of a deal. It is served to the two
// parties only; every field is visible to both — the cancel reason by
// decision 3 of docs/s3-hiring.md, revision reasons ride on the submissions
// they sent back.
type dealView struct {
	ID             string                   `json:"id"`
	OrderID        string                   `json:"order_id"`
	CustomerUserID string                   `json:"customer_user_id"`
	ExecutorUserID string                   `json:"executor_user_id"`
	Status         string                   `json:"status"`
	Terms          dealTermsView            `json:"terms"`
	Submissions    []*dealSubmissionView    `json:"submissions"`
	Version        int64                    `json:"version"`
	CreatedAt      string                   `json:"created_at"`
	StartedAt      *string                  `json:"started_at"`
	SubmittedAt    *string                  `json:"submitted_at"`
	DecidedAt      *string                  `json:"decided_at"`
	Reason         *string                  `json:"reason"`
	TermsVersion   int64                    `json:"terms_version"`
	TermsRevisions []*dealTermsRevisionView `json:"terms_revisions"`
}

type dealTermsView struct {
	Amount             string  `json:"amount"`
	Currency           string  `json:"currency"`
	Deadline           *string `json:"deadline"`
	RevisionsIncluded  int32   `json:"revisions_included"`
	AcceptanceCriteria *string `json:"acceptance_criteria"`
}

type dealTermsRevisionView struct {
	Version          int64         `json:"version"`
	Terms            dealTermsView `json:"terms"`
	ProposedByUserID string        `json:"proposed_by_user_id"`
	Status           string        `json:"status"`
	ResponseReason   *string       `json:"response_reason"`
	Message          string        `json:"message"`
	CreatedAt        string        `json:"created_at"`
	ResolvedAt       *string       `json:"resolved_at"`
}

type dealSubmissionView struct {
	Iteration      int64   `json:"iteration"`
	Result         string  `json:"result"`
	SubmittedAt    string  `json:"submitted_at"`
	RevisionReason *string `json:"revision_reason"`
}

func dealJSON(d *taskpb.Deal) *dealView {
	view := &dealView{
		ID:             d.Id,
		OrderID:        d.OrderId,
		CustomerUserID: d.CustomerUserId,
		ExecutorUserID: d.ExecutorUserId,
		Status:         d.Status,
		Version:        d.Version,
		TermsVersion:   d.TermsVersion,
		TermsRevisions: []*dealTermsRevisionView{},
		CreatedAt:      utcString(d.CreatedAt),
		StartedAt:      optionalTimestamp(d.StartedAt),
		SubmittedAt:    optionalTimestamp(d.SubmittedAt),
		DecidedAt:      optionalTimestamp(d.DecidedAt),
		Submissions:    []*dealSubmissionView{},
		Terms: dealTermsView{
			Amount:            d.Terms.Amount,
			Currency:          d.Terms.Currency,
			RevisionsIncluded: d.Terms.RevisionsIncluded,
		},
	}
	if d.Terms.Deadline != "" {
		view.Terms.Deadline = &d.Terms.Deadline
	}
	if d.Terms.AcceptanceCriteria != "" {
		view.Terms.AcceptanceCriteria = &d.Terms.AcceptanceCriteria
	}
	if d.Reason != "" {
		view.Reason = &d.Reason
	}
	for _, revision := range d.TermsRevisions {
		if revision == nil || revision.Terms == nil {
			continue
		}
		item := &dealTermsRevisionView{
			Version: revision.Version, Terms: dealTermsView{Amount: revision.Terms.Amount, Currency: revision.Terms.Currency,
				RevisionsIncluded: revision.Terms.RevisionsIncluded}, ProposedByUserID: revision.ProposedByUserId,
			Status: revision.Status, Message: revision.Message, CreatedAt: utcString(revision.CreatedAt),
		}
		if revision.Terms.Deadline != "" {
			item.Terms.Deadline = &revision.Terms.Deadline
		}
		if revision.Terms.AcceptanceCriteria != "" {
			item.Terms.AcceptanceCriteria = &revision.Terms.AcceptanceCriteria
		}
		if revision.ResponseReason != "" {
			item.ResponseReason = &revision.ResponseReason
		}
		item.ResolvedAt = optionalTimestamp(revision.ResolvedAt)
		view.TermsRevisions = append(view.TermsRevisions, item)
	}
	for _, s := range d.Submissions {
		item := &dealSubmissionView{
			Iteration:   s.Iteration,
			Result:      s.Result,
			SubmittedAt: utcString(s.SubmittedAt),
		}
		if s.RevisionReason != "" {
			item.RevisionReason = &s.RevisionReason
		}
		view.Submissions = append(view.Submissions, item)
	}
	return view
}

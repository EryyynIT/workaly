package main

import (
	"context"
	"net/http"
	"strconv"

	chatpb "github.com/EryyynIT/workaly/auth-service/pb/chatpb"
	taskpb "github.com/EryyynIT/workaly/auth-service/pb/taskpb"
	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (app *application) writeChatError(c *gin.Context, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		c.JSON(http.StatusBadRequest, gin.H{"error": status.Convert(err).Message()})
	case codes.NotFound:
		c.JSON(http.StatusNotFound, gin.H{"error": "conversation not found"})
	case codes.FailedPrecondition, codes.AlreadyExists:
		c.JSON(http.StatusConflict, gin.H{"error": status.Convert(err).Message()})
	case codes.Unavailable:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "chat or task service unavailable"})
	case codes.DeadlineExceeded:
		c.JSON(http.StatusGatewayTimeout, gin.H{"error": "operation timed out; result may be unknown"})
	default:
		app.writeOrderError(c, err)
	}
}

type sendChatRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	Text           string `json:"text"`
}

func (app *application) openTaskConversation(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	deal, err := app.orders.GetDeal(ctx, &taskpb.GetDealRequest{ActorUserId: actor, OrderId: c.Param("id")})
	if err != nil {
		app.writeOrderError(c, err)
		return
	}
	conversation, err := app.chat.OpenTaskConversation(ctx, &chatpb.OpenTaskConversationRequest{ActorUserId: actor, DealId: deal.Id})
	if err != nil {
		app.writeChatError(c, err)
		return
	}
	c.JSON(http.StatusOK, conversation)
}
func (app *application) getConversation(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	conversation, err := app.chat.GetConversation(ctx, &chatpb.GetConversationRequest{ActorUserId: actor, ConversationId: c.Param("id")})
	if err != nil {
		app.writeChatError(c, err)
		return
	}
	c.JSON(http.StatusOK, conversation)
}

func (app *application) sendChatMessage(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	var req sendChatRequest
	if err := bindJSON(c, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	message, err := app.chat.SendMessage(ctx, &chatpb.SendMessageRequest{ActorUserId: actor, ConversationId: c.Param("id"), IdempotencyKey: req.IdempotencyKey, Text: req.Text})
	if err != nil {
		app.writeChatError(c, err)
		return
	}
	c.JSON(http.StatusCreated, message)
}
func (app *application) listChatMessages(c *gin.Context) {
	actor, ok := app.actor(c)
	if !ok {
		return
	}
	size := int32(0)
	if raw := c.Query("page_size"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "page_size must be an integer"})
			return
		}
		size = int32(n)
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), requestTimeout)
	defer cancel()
	response, err := app.chat.ListMessages(ctx, &chatpb.ListMessagesRequest{ActorUserId: actor, ConversationId: c.Param("id"), PageToken: c.Query("page_token"), PageSize: size})
	if err != nil {
		app.writeChatError(c, err)
		return
	}
	c.JSON(http.StatusOK, response)
}

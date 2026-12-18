package main

var schema = []string{
	`CREATE EXTENSION IF NOT EXISTS pgcrypto`,
	`CREATE TABLE IF NOT EXISTS conversations (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), domain TEXT NOT NULL, resource_id UUID NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE(domain, resource_id))`,
	`CREATE TABLE IF NOT EXISTS messages (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), conversation_id UUID NOT NULL REFERENCES conversations(id), author_user_id UUID NOT NULL, idempotency_key TEXT NOT NULL, body TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE(conversation_id, author_user_id, idempotency_key))`,
	`CREATE INDEX IF NOT EXISTS messages_history ON messages(conversation_id, created_at DESC, id DESC)`,
	`CREATE TABLE IF NOT EXISTS outbox (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), event_type TEXT NOT NULL, aggregate_id UUID NOT NULL, payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ)`,
}

package main

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSignedCursor(t *testing.T) {
	secret := []byte(strings.Repeat("x", 32))
	body := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e6f|2026-11-02T12:00:00Z|019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e70"
	token := sign(secret, body)
	if got, ok := verify(secret, token); !ok || got != body {
		t.Fatalf("verify(%q) = %q, %v", token, got, ok)
	}
	if _, ok := verify([]byte(strings.Repeat("y", 32)), token); ok {
		t.Fatal("accepted cursor signed with another secret")
	}
	if _, ok := verify(secret, token+"x"); ok {
		t.Fatal("accepted tampered cursor")
	}
}

func TestDecodePageToken(t *testing.T) {
	secret := []byte(strings.Repeat("s", 32))
	conversation := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e6f"
	messageID := "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e70"
	at := time.Date(2026, 11, 2, 12, 0, 0, 123456789, time.UTC)
	valid := sign(secret, conversation+"|"+at.Format(time.RFC3339Nano)+"|"+messageID)
	gotAt, gotID, err := decodePageToken(secret, valid, conversation)
	if err != nil || !gotAt.Equal(at) || gotID != messageID {
		t.Fatalf("decodePageToken(valid) = %v, %q, %v", gotAt, gotID, err)
	}

	cases := []struct {
		name  string
		token string
		conv  string
	}{
		{"tampered signature", valid + "x", conversation},
		{"another secret", sign([]byte(strings.Repeat("t", 32)), conversation+"|"+at.Format(time.RFC3339Nano)+"|"+messageID), conversation},
		{"foreign conversation", sign(secret, "019a2b7e-7c3a-7b1a-8f0e-1a2b3c4d5e71|"+at.Format(time.RFC3339Nano)+"|"+messageID), conversation},
		{"bad date", sign(secret, conversation+"|not-a-date|"+messageID), conversation},
		{"non-UUID", sign(secret, conversation+"|"+at.Format(time.RFC3339Nano)+"|not-a-uuid"), conversation},
		{"malformed parts", sign(secret, conversation+"|"+at.Format(time.RFC3339Nano)), conversation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := decodePageToken(secret, tc.token, tc.conv)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("decodePageToken(%q) error = %v, want InvalidArgument", tc.token, err)
			}
		})
	}
}

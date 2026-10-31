package main

import (
	"database/sql"
	"strings"
	"testing"
	"time"
)

func TestLoadDealTimerConfig(t *testing.T) {
	cfg, err := loadDealTimerConfig(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.autoAcceptAfter != 72*time.Hour || cfg.revisionTimeout != 7*24*time.Hour || cfg.interval != time.Minute {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	values := map[string]string{
		"TASK_AUTO_ACCEPT_AFTER": "3h",
		"TASK_REVISION_TIMEOUT":  "168h",
		"TASK_TIMER_INTERVAL":    "30s",
	}
	cfg, err = loadDealTimerConfig(func(key string) string { return values[key] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.autoAcceptAfter != 3*time.Hour || cfg.revisionTimeout != 168*time.Hour || cfg.interval != 30*time.Second {
		t.Fatalf("unexpected configured values: %+v", cfg)
	}
}

func TestLoadDealTimerConfigRejectsInvalidDurations(t *testing.T) {
	for key, value := range map[string]string{
		"TASK_AUTO_ACCEPT_AFTER": "invalid",
		"TASK_REVISION_TIMEOUT":  "0s",
		"TASK_TIMER_INTERVAL":    "-1m",
	} {
		t.Run(key, func(t *testing.T) {
			_, err := loadDealTimerConfig(func(name string) string {
				if name == key {
					return value
				}
				return ""
			})
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected invalid %s duration error, got %v", key, err)
			}
		})
	}
}

func TestIsDealTimerTransitionCommitted(t *testing.T) {
	cases := []struct {
		dealStatus, orderStatus string
		transition              dealTimerTransition
		want                    bool
	}{
		{"completed", "completed", autoAcceptTransition, true},
		{"completed", "submitted", autoAcceptTransition, false},
		{"in_progress", "in_progress", autoRevisionTransition, true},
		{"in_progress", "submitted", autoRevisionTransition, false},
	}
	for _, tc := range cases {
		if got := isDealTimerTransitionCommitted(tc.dealStatus, tc.orderStatus, tc.transition); got != tc.want {
			t.Errorf("%s/%s transition %v = %v, want %v", tc.dealStatus, tc.orderStatus, tc.transition, got, tc.want)
		}
	}
}

func TestSelectDealTimerTransition(t *testing.T) {
	now := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
	cfg := dealTimerConfig{autoAcceptAfter: 72 * time.Hour, revisionTimeout: 7 * 24 * time.Hour}
	cases := []struct {
		name                string
		status, orderStatus string
		submittedAt         sql.NullTime
		revisionAt          sql.NullTime
		want                dealTimerTransition
	}{
		{"due submitted", "submitted", "submitted", sql.NullTime{Time: now.Add(-72 * time.Hour), Valid: true}, sql.NullTime{}, autoAcceptTransition},
		{"fresh submitted", "submitted", "submitted", sql.NullTime{Time: now.Add(-71 * time.Hour), Valid: true}, sql.NullTime{}, noTimerTransition},
		{"manual accept won", "completed", "completed", sql.NullTime{}, sql.NullTime{}, noTimerTransition},
		{"due revision", "revision_requested", "in_progress", sql.NullTime{}, sql.NullTime{Time: now.Add(-7 * 24 * time.Hour), Valid: true}, autoRevisionTransition},
		{"fresh revision", "revision_requested", "in_progress", sql.NullTime{}, sql.NullTime{Time: now.Add(-6 * 24 * time.Hour), Valid: true}, noTimerTransition},
		{"manual resubmission won", "submitted", "submitted", sql.NullTime{Time: now, Valid: true}, sql.NullTime{}, noTimerTransition},
		{"inconsistent order state", "submitted", "completed", sql.NullTime{Time: now.Add(-100 * time.Hour), Valid: true}, sql.NullTime{}, noTimerTransition},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := selectDealTimerTransition(tc.status, tc.orderStatus, tc.submittedAt, tc.revisionAt, now, cfg); got != tc.want {
				t.Fatalf("transition = %v, want %v", got, tc.want)
			}
		})
	}
}

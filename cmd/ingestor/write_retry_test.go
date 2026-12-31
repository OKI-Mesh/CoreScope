package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func shrinkRetryTimes(t *testing.T, first, max, budget time.Duration) {
	t.Helper()
	oldFirst, oldMax, oldBudget := writeRetryFirstDelay, writeRetryMaxDelay, writeRetryBudget
	writeRetryFirstDelay, writeRetryMaxDelay, writeRetryBudget = first, max, budget
	t.Cleanup(func() {
		writeRetryFirstDelay, writeRetryMaxDelay, writeRetryBudget = oldFirst, oldMax, oldBudget
	})
}

func TestRetryOnConnectionSucceedsAfterOutage(t *testing.T) {
	shrinkRetryTimes(t, time.Millisecond, 4*time.Millisecond, time.Minute)
	outage := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	calls := 0
	err := retryOnConnection(context.Background(), "test write", func() error {
		calls++
		if calls < 4 {
			return outage
		}
		return nil
	})
	if err != nil {
		t.Fatalf("want success once the database returns, got %v", err)
	}
	if calls != 4 {
		t.Errorf("calls = %d, want 4", calls)
	}
}

func TestRetryOnConnectionDoesNotRepeatStatementErrors(t *testing.T) {
	shrinkRetryTimes(t, time.Millisecond, 4*time.Millisecond, time.Minute)
	violation := &pgconn.PgError{Code: "23505"}
	calls := 0
	err := retryOnConnection(context.Background(), "test write", func() error {
		calls++
		return violation
	})
	if !errors.Is(err, violation) {
		t.Fatalf("want the constraint error back, got %v", err)
	}
	if calls != 1 {
		t.Errorf("calls = %d, want 1: a statement error fails the same way every time", calls)
	}
}

func TestRetryOnConnectionGivesUpWhenBudgetIsSpent(t *testing.T) {
	shrinkRetryTimes(t, time.Millisecond, 2*time.Millisecond, 20*time.Millisecond)
	outage := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	calls := 0
	err := retryOnConnection(context.Background(), "test write", func() error {
		calls++
		return outage
	})
	if !errors.Is(err, outage) {
		t.Fatalf("want the last connection error back, got %v", err)
	}
	if calls < 2 {
		t.Errorf("calls = %d, want at least 2 attempts before giving up", calls)
	}
}

func TestRetryOnConnectionStopsOnShutdown(t *testing.T) {
	shrinkRetryTimes(t, time.Hour, time.Hour, 2*time.Hour)
	outage := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- retryOnConnection(ctx, "test write", func() error { return outage })
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, outage) {
			t.Errorf("want the last connection error back, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retry kept waiting after the context was cancelled")
	}
}

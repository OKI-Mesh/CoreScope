package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWaitUntilReadyReturnsOnceTheCheckPasses(t *testing.T) {
	calls := 0
	err := waitUntilReady(t.Context(), time.Second, time.Millisecond, func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("pending migrations")
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("err=%v calls=%d, want nil and 3", err, calls)
	}
}

func TestWaitUntilReadyGivesUpAtTheTimeout(t *testing.T) {
	cause := errors.New("pending migrations")
	err := waitUntilReady(t.Context(), 20*time.Millisecond, 5*time.Millisecond, func(context.Context) error { return cause })
	if !errors.Is(err, cause) {
		t.Fatalf("err = %v, want it to wrap the last check error", err)
	}
}

func TestWaitUntilReadyStopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := waitUntilReady(ctx, time.Minute, time.Hour, func(context.Context) error { return errors.New("pending") })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

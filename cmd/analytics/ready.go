package main

import (
	"context"
	"fmt"
	"log"
	"time"
)

// readyPoll is how long waitUntilReady sleeps between checks.
const readyPoll = 2 * time.Second

// waitUntilReady calls check until it succeeds, the context ends or timeout
// passes. The ingestor applies the migrations when it starts, and the analytics
// service starts beside it, so the schema may not be ready for a few seconds.
func waitUntilReady(ctx context.Context, timeout time.Duration, poll time.Duration, check func(context.Context) error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := check(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().Add(poll).After(deadline) {
			return fmt.Errorf("database not ready after %s: %w", timeout, err)
		}
		log.Printf("waiting for the database schema: %v", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

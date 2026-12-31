package main

import (
	"context"
	"log"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/dbconn"
)

// A write that fails because the database cannot be reached is tried again
// instead of dropped. The ingest worker is single and ordered, so the retry
// holds the queue: the buffer fills while Postgres is down and drains when it
// returns, and a message is lost only when the buffer itself overflows or the
// budget below runs out.
//
// They are variables so a test can shrink them.
var (
	writeRetryFirstDelay = 500 * time.Millisecond
	writeRetryMaxDelay   = 30 * time.Second
	writeRetryBudget     = 10 * time.Minute
)

// retryOnConnection runs write until it succeeds, fails with an error that is
// not a connection error, the context ends, or the budget is spent. The delay
// between attempts doubles up to writeRetryMaxDelay. The error it returns is
// the last one write gave.
func retryOnConnection(ctx context.Context, what string, write func() error) error {
	delay := writeRetryFirstDelay
	deadline := time.Now().Add(writeRetryBudget)
	for attempt := 1; ; attempt++ {
		err := write()
		if err == nil || !dbconn.IsConnectionError(err) {
			return err
		}
		if time.Now().Add(delay).After(deadline) {
			log.Printf("[db] %s: giving up after %d attempt(s), the database is still unreachable: %v", what, attempt, err)
			return err
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("[db] %s: database unreachable, retrying in %s (attempt %d): %v", what, delay, attempt, err)
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay *= 2
		if delay > writeRetryMaxDelay {
			delay = writeRetryMaxDelay
		}
	}
}

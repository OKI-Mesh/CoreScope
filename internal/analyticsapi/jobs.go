package analyticsapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrUnknownID is returned for an id that was never issued or has been evicted.
var ErrUnknownID = errors.New("unknown prune request id")

// maxPubkeys bounds one request. The preview lists every node outside the
// geofilter, so a request is never larger than the node table.
const maxPubkeys = 100000

// resultKeepFor is how long a finished request stays readable.
const resultKeepFor = 24 * time.Hour

// Jobs runs prune requests and remembers how they went. State is in memory: a
// restart forgets pending and finished requests, and the admin previews again.
type Jobs struct {
	deleteNodes func(ctx context.Context, pubkeys []string) (int64, error)
	now         func() time.Time

	mu       sync.Mutex
	byID     map[string]*Status
	finished sync.WaitGroup
}

// NewJobs builds a Jobs whose requests call deleteNodes.
func NewJobs(deleteNodes func(ctx context.Context, pubkeys []string) (int64, error)) *Jobs {
	return &Jobs{deleteNodes: deleteNodes, now: time.Now, byID: make(map[string]*Status)}
}

// Submit accepts a request and starts its delete in the background. A request
// with no public keys is accepted and finishes at once with nothing deleted. ctx bounds
// the delete, so it should be the service's context and not the HTTP request's.
func (j *Jobs) Submit(ctx context.Context, pubkeys []string) (string, error) {
	if len(pubkeys) > maxPubkeys {
		return "", fmt.Errorf("request has %d pubkeys, the limit is %d", len(pubkeys), maxPubkeys)
	}
	id, err := newID()
	if err != nil {
		return "", err
	}
	j.mu.Lock()
	j.evictLocked()
	j.byID[id] = &Status{ID: id, State: Pending, RequestedAt: j.now().UTC()}
	j.mu.Unlock()

	j.finished.Add(1)
	go func() {
		defer j.finished.Done()
		deleted, err := j.deleteNodes(ctx, pubkeys)
		j.mu.Lock()
		defer j.mu.Unlock()
		done := j.now().UTC()
		st := j.byID[id]
		st.CompletedAt = &done
		st.Deleted = deleted
		if err != nil {
			st.State = Failed
			st.Error = err.Error()
			return
		}
		st.State = Done
	}()
	return id, nil
}

// Get returns the status of a request.
func (j *Jobs) Get(id string) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	st, ok := j.byID[id]
	if !ok {
		return Status{}, ErrUnknownID
	}
	return *st, nil
}

// Wait blocks until every accepted request has finished. Shutdown calls it so
// a delete is not cut off halfway.
func (j *Jobs) Wait() { j.finished.Wait() }

func (j *Jobs) evictLocked() {
	cutoff := j.now().Add(-resultKeepFor)
	for id, st := range j.byID {
		if st.CompletedAt != nil && st.CompletedAt.Before(cutoff) {
			delete(j.byID, id)
		}
	}
}

func newID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generating request id: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// ValidID reports whether id has the form newID produces.
func ValidID(id string) bool {
	if len(id) != 16 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

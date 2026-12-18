// Package analyticsapi is the internal HTTP API that cmd/analytics serves and
// cmd/server calls. The server's database handle is read-only, so it hands
// analytics, which holds the write handle, what has to be written: the
// admin-confirmed public keys of nodes to delete, and the multi-byte capability
// it inferred from packets.
package analyticsapi

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
)

// State is where a prune request stands.
type State string

const (
	// Pending means the request is accepted and the delete has not finished.
	Pending State = "pending"
	// Done means the delete finished.
	Done State = "done"
	// Failed means the delete returned an error.
	Failed State = "error"
)

// Request is the body of POST /prune: the public keys the admin confirmed.
type Request struct {
	Pubkeys []string `json:"pubkeys"`
}

// Accepted is the response to POST /prune.
type Accepted struct {
	ID string `json:"id"`
}

// Status is the response to GET /prune/{id}.
type Status struct {
	ID          string     `json:"id"`
	State       State      `json:"state"`
	Deleted     int64      `json:"deleted"`
	RequestedAt time.Time  `json:"requestedAt"`
	CompletedAt *time.Time `json:"completedAt,omitempty"`
	Error       string     `json:"error,omitempty"`
}

// MultibyteRequest is the body of POST /multibyte-caps.
type MultibyteRequest struct {
	Entries multibyte.Snapshot `json:"entries"`
}

// Failure is the body of every non-2xx response.
type Failure struct {
	Error string `json:"error"`
}

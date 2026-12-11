// Package multibyte turns the multi-byte capability the server infers from
// observed packets into stored node columns. The server computes a Snapshot and
// sends it to the analytics service, which persists it: the server's database
// handle is read-only.
package multibyte

import (
	"context"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"sort"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Entry is one node's inferred capability. Status is the label the server
// computes ("confirmed", "suspected" or "unknown"); Evidence says what it was
// inferred from.
type Entry struct {
	PublicKey string `json:"public_key"`
	Status    string `json:"status"`
	Evidence  string `json:"evidence,omitempty"`
}

// Snapshot is the capability of every node the server has an opinion on.
type Snapshot []Entry

// Result counts what applying a Snapshot did.
type Result struct {
	Read       int   `json:"read"`       // entries received
	Skipped    int   `json:"skipped"`    // entries with status "unknown"
	Invalid    int   `json:"invalid"`    // entries whose status is not a known label
	Duplicates int   `json:"duplicates"` // entries for a node already seen in the snapshot
	Updated    int64 `json:"updated"`    // node rows that changed
}

// Plan returns the capabilities to store, one per node and sorted by public key,
// with the counts for everything it left out.
//
// An "unknown" entry is never stored: a snapshot with a blank must not overwrite
// a value that an earlier snapshot confirmed or suspected. The SQL is UPDATE ...
// FROM, which applies an arbitrary one of several matching rows, so duplicates
// are resolved here by keeping the highest level (the first one on a tie). Keys
// are compared lowercased, which is how nodes.public_key is stored.
func (s Snapshot) Plan() ([]nodes.MultibyteCap, Result) {
	res := Result{Read: len(s)}
	best := make(map[string]nodes.MultibyteCap, len(s))
	for _, e := range s {
		status, ok := types.ParseMultibyteSupport(e.Status)
		if !ok {
			res.Invalid++
			continue
		}
		if status == types.MultibyteUnknown {
			res.Skipped++
			continue
		}
		key := strings.ToLower(e.PublicKey)
		c := nodes.MultibyteCap{PublicKey: key, Sup: int32(status), Evidence: e.Evidence}
		if cur, ok := best[key]; ok {
			res.Duplicates++
			if c.Sup <= cur.Sup {
				continue
			}
		}
		best[key] = c
	}
	caps := make([]nodes.MultibyteCap, 0, len(best))
	for _, c := range best {
		caps = append(caps, c)
	}
	sort.Slice(caps, func(i, j int) bool { return caps[i].PublicKey < caps[j].PublicKey })
	return caps, res
}

// Persist stores the snapshot's capabilities and returns what it did. An empty
// snapshot, or one with nothing to store, changes nothing.
func (s Snapshot) Persist(ctx context.Context, db *database.DB) (Result, error) {
	caps, res := s.Plan()
	n, err := db.UpdateNodeMultibyteCaps(ctx, caps)
	if err != nil {
		return res, err
	}
	res.Updated = n
	return res, nil
}

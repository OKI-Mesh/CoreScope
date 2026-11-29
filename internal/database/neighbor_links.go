package database

import (
	"context"
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
)

// ListNeighborLinks returns the stored links of the UTC days from through to,
// to excluded, ordered by day, kind and ends.
func (db *DB) ListNeighborLinks(ctx context.Context, from, to time.Time) ([]neighbors.Link, error) {
	rows, err := db.q.ListNeighborLinks(ctx, pgdb.ListNeighborLinksParams{FromDay: from, ToDay: to})
	if err != nil {
		return nil, err
	}
	links := make([]neighbors.Link, len(rows))
	for i, r := range rows {
		kind, ok := neighbors.ParseKind(r.Kind)
		if !ok {
			return nil, fmt.Errorf("neighbor link on %s has unknown kind %q", r.Day.Format("2006-01-02"), r.Kind)
		}
		links[i] = neighbors.Link{
			Day:                r.Day,
			Kind:               kind,
			Sender:             r.Sender,
			Receiver:           r.Receiver,
			SenderPrefix:       r.SenderPrefix,
			ReceiverPrefix:     r.ReceiverPrefix,
			SenderCandidates:   candidatesOrNil(r.SenderCandidates),
			ReceiverCandidates: candidatesOrNil(r.ReceiverCandidates),
			Transmissions:      r.Transmissions,
			Observations:       r.Observations,
			SNR:                neighbors.Signal{Count: r.SnrCount, Sum: r.SnrSum, Min: r.SnrMin, Max: r.SnrMax},
			RSSI:               neighbors.Signal{Count: r.RssiCount, Sum: r.RssiSum, Min: r.RssiMin, Max: r.RssiMax},
			FirstSeen:          r.FirstSeen.UTC(),
			LastSeen:           r.LastSeen.UTC(),
			Observers:          candidatesOrNil(r.Observers),
		}
	}
	return links, nil
}

// candidatesOrNil gives an end with no candidates a nil slice rather than the
// empty array the database returns.
func candidatesOrNil(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	return keys
}

// ListNodePubkeysByRegion returns the nodes whose adverts were heard by an
// observer in one of the regions of regionParam, a comma-separated list of IATA
// codes. A blank region, or "All", returns nil.
func (db *DB) ListNodePubkeysByRegion(ctx context.Context, regionParam string) ([]string, error) {
	codes := observers.RegionCodes(regionParam)
	if len(codes) == 0 {
		return nil, nil
	}
	keys, err := db.q.ListNodePubkeysByRegion(ctx, codes)
	if err != nil {
		return nil, fmt.Errorf("list nodes for region %q: %w", regionParam, err)
	}
	return keys, nil
}

// NodeDegree is how many distinct nodes a node has been linked to.
type NodeDegree struct {
	Pubkey string
	Degree int
}

// ListNodeDegrees returns the degree of every node that appears in a stored link
// with both ends known, counted over every stored day.
func (db *DB) ListNodeDegrees(ctx context.Context) ([]NodeDegree, error) {
	rows, err := db.q.ListNodeDegrees(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]NodeDegree, len(rows))
	for i, r := range rows {
		out[i] = NodeDegree{Pubkey: r.Pubkey, Degree: int(r.Degree)}
	}
	return out, nil
}

package database

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

// advert is what the input says about its node, as of reportedAt.
func (n NodeInput) advert(reportedAt time.Time) nodes.Advert {
	return nodes.Advert{
		PublicKey:  normalizeKey(n.PublicKey),
		Name:       n.Name,
		Position:   nodes.PositionOf(n.Lat, n.Lon),
		Telemetry:  nodes.Telemetry{BatteryMv: n.BatteryMv, TemperatureC: n.TemperatureC},
		ReportedAt: reportedAt,
	}
}

// NodeHistoryBaseline returns what a new advert from the node is compared with:
// its newest recorded name and position, from node_history or else from the
// nodes row. It returns nil for a node that has no row yet.
func (db *DB) NodeHistoryBaseline(ctx context.Context, pubkey string) (*nodes.Baseline, error) {
	row, err := db.q.GetNodeHistoryBaseline(ctx, normalizeKey(pubkey))
	if err != nil {
		if err = notFound(err); errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("node history baseline %s: %w", pubkey, err)
	}
	return &nodes.Baseline{
		Name:     fromPgText(row.Name),
		Position: nodes.PositionOf(fromPgFloat8(row.Lat), fromPgFloat8(row.Lon)),
	}, nil
}

// InsertNodeHistory stores one history entry. An entry for the same node and
// reported_at that already exists is left alone.
func (db *DB) InsertNodeHistory(ctx context.Context, e nodes.HistoryEntry) error {
	params := pgdb.InsertNodeHistoryParams{
		NodePubkey:   normalizeKey(e.PublicKey),
		ReportedAt:   e.ReportedAt,
		Name:         toPgTextPtr(e.Name),
		BatteryMv:    toPgInt4Ptr(e.Telemetry.BatteryMv),
		TemperatureC: toPgFloat8Ptr(e.Telemetry.TemperatureC),
	}
	if e.Position != nil {
		params.Lat = toPgFloat8Ptr(&e.Position.Lat)
		params.Lon = toPgFloat8Ptr(&e.Position.Lon)
	}
	if err := db.q.InsertNodeHistory(ctx, params); err != nil {
		return fmt.Errorf("insert node history %s: %w", e.PublicKey, err)
	}
	return nil
}

// ListNodeHistory returns a node's history, oldest first. A nil since returns all of it.
func (db *DB) ListNodeHistory(ctx context.Context, pubkey string, since *time.Time) ([]nodes.HistoryEntry, error) {
	rows, err := db.q.ListNodeHistory(ctx, pgdb.ListNodeHistoryParams{
		NodePubkey: normalizeKey(pubkey),
		Since:      toPgTimestamptzPtr(since),
	})
	if err != nil {
		return nil, fmt.Errorf("list node history %s: %w", pubkey, err)
	}
	out := make([]nodes.HistoryEntry, 0, len(rows))
	for _, r := range rows {
		out = append(out, nodes.HistoryEntry{
			PublicKey:  r.NodePubkey,
			ReportedAt: r.ReportedAt.UTC(),
			Name:       fromPgText(r.Name),
			Position:   nodes.PositionOf(fromPgFloat8(r.Lat), fromPgFloat8(r.Lon)),
			Telemetry:  nodes.Telemetry{BatteryMv: fromPgInt4(r.BatteryMv), TemperatureC: fromPgFloat8(r.TemperatureC)},
		})
	}
	return out, nil
}

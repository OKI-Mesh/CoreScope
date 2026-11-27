package database

import (
	"context"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5/pgtype"
)

// ChunkQuery pages through transmissions in id order. AfterID is exclusive.
// Since is inclusive and Until is exclusive, both compared against a
// transmission's last activity (last_seen, else first_seen); a nil bound is
// open. Limit must not be negative; zero returns nothing.
type ChunkQuery struct {
	AfterID int64
	Since   *time.Time
	Until   *time.Time
	Limit   int
}

func sinceParam(t *time.Time) pgtype.Timestamptz {
	if t == nil {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: *t, Valid: true}
}

func (db *DB) ListTransmissionsChunk(ctx context.Context, q ChunkQuery) ([]transmissions.Transmission, error) {
	rows, err := db.q.ListTransmissionsChunk(ctx, pgdb.ListTransmissionsChunkParams{
		AfterID:  q.AfterID,
		Since:    sinceParam(q.Since),
		Until:    sinceParam(q.Until),
		RowLimit: int32(q.Limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]transmissions.Transmission, 0, len(rows))
	for _, r := range rows {
		out = append(out, transmissions.Transmission{
			ID:          int64(r.ID),
			Hash:        r.Hash,
			RawHex:      types.RawFrame(r.RawHex).Hex(),
			FirstSeen:   r.FirstSeen.UTC(),
			RouteType:   r.RouteType,
			PayloadType: r.PayloadType,
			DecodedJSON: textValue(r.DecodedJson),
			ScopeName:   scopeNameOf(r.ScopeName, r.ScopeMatch),
		})
	}
	return out, nil
}

func (db *DB) CountTransmissionsSince(ctx context.Context, since *time.Time) (int64, error) {
	return db.q.CountTransmissionsSince(ctx, sinceParam(since))
}

// ListObservationsForTransmissions groups the observations of txIDs by
// transmission id, newest first within each, with their path hops attached.
func (db *DB) ListObservationsForTransmissions(ctx context.Context, txIDs []int64) (map[int64][]transmissions.Observation, error) {
	rows, err := db.q.ListObservationsByTransmissionIDs(ctx, txIDs)
	if err != nil {
		return nil, err
	}

	out := make(map[int64][]transmissions.Observation, len(txIDs))
	for _, r := range rows {
		out[r.TransmissionID] = append(out[r.TransmissionID], transmissions.Observation{
			ID:             r.ID,
			TransmissionID: r.TransmissionID,
			ObserverID:     r.ObserverID,
			ObserverName:   r.ObserverName,
			ObserverIATA:   r.ObserverIata,
			Direction:      r.Direction,
			SNR:            fromPgFloat8(r.Snr),
			RSSI:           fromPgFloat8(r.Rssi),
			Score:          fromPgFloat8(r.Score),
			Path:           pathHops(r.HopPrefixes, r.HopResolved),
			Timestamp:      r.Timestamp.UTC(),
		})
	}
	return out, nil
}

// textValue is the empty string for NULL.
func textValue(v pgtype.Text) string {
	if v.Valid {
		return v.String
	}
	return ""
}

// ListObservationsAfterID returns up to limit observations with id > afterID, oldest first.
func (db *DB) ListObservationsAfterID(ctx context.Context, afterID int64, limit int) ([]transmissions.Observation, error) {
	rows, err := db.q.ListObservationsAfterID(ctx, pgdb.ListObservationsAfterIDParams{
		AfterID:  afterID,
		RowLimit: int32(limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]transmissions.Observation, len(rows))
	for i, r := range rows {
		out[i] = transmissions.Observation{
			ID:             r.ID,
			TransmissionID: r.TransmissionID,
			ObserverID:     r.ObserverID,
			ObserverName:   r.ObserverName,
			ObserverIATA:   r.ObserverIata,
			Direction:      r.Direction,
			SNR:            fromPgFloat8(r.Snr),
			RSSI:           fromPgFloat8(r.Rssi),
			Score:          fromPgFloat8(r.Score),
			Path:           pathHops(r.HopPrefixes, r.HopResolved),
			Timestamp:      r.Timestamp.UTC(),
		}
	}
	return out, nil
}

// pathHops pairs the two parallel hop arrays; "" in resolved means unresolved.
func pathHops(prefixes, resolved []string) []transmissions.PathHop {
	if len(prefixes) == 0 {
		return nil
	}
	hops := make([]transmissions.PathHop, len(prefixes))
	for i, p := range prefixes {
		hops[i] = transmissions.PathHop{Prefix: p}
		if i < len(resolved) && resolved[i] != "" {
			r := resolved[i]
			hops[i].ResolvedPubkey = &r
		}
	}
	return hops
}

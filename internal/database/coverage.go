package database

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/OKI-Mesh/CoreScope/internal/coverage"
	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
)

func (db *DB) ListCoverage(ctx context.Context, q coverage.Query) ([]coverage.Reception, error) {
	rxPubkey := pgtype.Text{String: q.RxPubkey, Valid: q.RxPubkey != ""}
	since := pgtype.Timestamptz{}
	if q.Since != nil {
		since = pgtype.Timestamptz{Time: q.Since.UTC(), Valid: true}
	}

	if len(q.HeardKeys) == 0 {
		rows, err := db.q.ListCoverageAnyNode(ctx, pgdb.ListCoverageAnyNodeParams{
			MinLat: q.MinLat, MaxLat: q.MaxLat, MinLon: q.MinLon, MaxLon: q.MaxLon,
			RxPubkey: rxPubkey, Since: since,
		})
		if err != nil {
			return nil, err
		}
		out := make([]coverage.Reception, len(rows))
		for i, r := range rows {
			out[i] = reception(pgdb.ListCoverageRow(r))
		}
		return out, nil
	}

	rows, err := db.q.ListCoverage(ctx, pgdb.ListCoverageParams{
		HeardKeys: normalizeKeys(q.HeardKeys),
		MinLat:    q.MinLat, MaxLat: q.MaxLat, MinLon: q.MinLon, MaxLon: q.MaxLon,
		RxPubkey: rxPubkey, Since: since,
	})
	if err != nil {
		return nil, err
	}
	out := make([]coverage.Reception, len(rows))
	for i, r := range rows {
		out[i] = reception(r)
	}
	return out, nil
}

func reception(r pgdb.ListCoverageRow) coverage.Reception {
	return coverage.Reception{
		Lat:      r.Lat,
		Lon:      r.Lon,
		SNR:      fromPgFloat8(r.Snr),
		RSSI:     fromPgInt4(r.Rssi),
		HeardKey: normalizeKey(r.HeardKey),
		RxAt:     r.RxAt.UTC(),
	}
}

func (db *DB) CountMobileReceptions(ctx context.Context, heardKeys []string) (receptions, clients int, err error) {
	r, err := db.q.CountMobileReceptions(ctx, normalizeKeys(heardKeys))
	if err != nil {
		return 0, 0, err
	}
	return int(r.Receptions), int(r.Clients), nil
}

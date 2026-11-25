package main

import (
	"context"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func upsertNode(ctx context.Context, s *Store, pubKey, name string, role types.NodeRole, lat, lon *float64, lastSeen time.Time) error {
	return s.db.CreateOrUpdateNode(ctx, database.NodeInput{
		PublicKey: pubKey,
		Name:      name,
		Role:      role,
		Lat:       lat,
		Lon:       lon,
		RxTime:    lastSeen,
		IngestNow: time.Now().UTC(),
	})
}

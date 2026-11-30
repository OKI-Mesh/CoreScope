package main

import (
	"context"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func upsertNode(ctx context.Context, s *Store, pubKey, name string, role types.NodeRole, lat, lon *float64, lastSeen time.Time) error {
	return s.db.CreateOrUpdateNode(ctx, nodes.Input{
		PublicKey: pubKey,
		Name:      name,
		Role:      role,
		Lat:       lat,
		Lon:       lon,
		RxTime:    lastSeen,
		IngestNow: time.Now().UTC(),
	})
}

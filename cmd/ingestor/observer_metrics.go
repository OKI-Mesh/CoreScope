package main

import (
	"context"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
)

// InsertMetrics inserts a metrics sample for an observer using ingestor wall clock.
func (s *Store) InsertMetrics(ctx context.Context, data *MetricsData) error {
	ts := RoundToInterval(time.Now().UTC(), s.sampleIntervalSec)

	err := s.db.CreateOrUpdateObserverMetrics(ctx, database.ObserverMetricsInput{
		ObserverID:  data.ObserverID,
		Timestamp:   ts,
		NoiseFloor:  data.NoiseFloor,
		TxAirSecs:   data.TxAirSecs,
		RxAirSecs:   data.RxAirSecs,
		RecvErrors:  data.RecvErrors,
		BatteryMv:   data.BatteryMv,
		PacketsSent: data.PacketsSent,
		PacketsRecv: data.PacketsRecv,
	})
	if err != nil {
		s.Stats.WriteErrors.Add(1)
		return fmt.Errorf("insert metrics: %w", err)
	}
	return nil
}

package main

import (
	"context"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

func (s *Server) observerMetrics(ctx context.Context, pubkey string, since, until *time.Time, resolution observers.Resolution, sampleIntervalSec int) ([]api.MetricsSample, []api.TimestampSeconds, error) {
	raw, err := s.db.GetObserverMetrics(ctx, pubkey, since, until, resolution)
	if err != nil {
		return nil, nil, err
	}
	samples, reboots := metricsSamples(raw, resolution.BucketSeconds(sampleIntervalSec))
	return samples, reboots, nil
}

// metricsSamples is the wire form of observers.Deltas: the samples with their
// rates, and the timestamps of the reboots among them.
func metricsSamples(raw []observers.Metric, bucketSeconds int) ([]api.MetricsSample, []api.TimestampSeconds) {
	deltas := observers.Deltas(raw, bucketSeconds)
	if deltas == nil {
		return nil, nil
	}
	samples := make([]api.MetricsSample, 0, len(deltas))
	var reboots []api.TimestampSeconds
	for _, d := range deltas {
		s := api.MetricsSample{
			Timestamp:     api.TimestampSeconds{Time: d.Timestamp},
			NoiseFloor:    d.NoiseFloor,
			BatteryMv:     d.BatteryMv,
			TxAirtimePct:  d.TxAirtimePct,
			RxAirtimePct:  d.RxAirtimePct,
			RecvErrorRate: d.RecvErrorRate,
		}
		if d.Reboot {
			isReboot := true
			s.IsRebootSample = &isReboot
			reboots = append(reboots, s.Timestamp)
		}
		samples = append(samples, s)
	}
	return samples, reboots
}

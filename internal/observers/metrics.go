package observers

import (
	"fmt"
	"math"
	"time"
)

// Resolution selects how observer metrics are aggregated.
type Resolution string

const (
	Raw    Resolution = "5m"
	Hourly Resolution = "1h"
	Daily  Resolution = "1d"
)

// ParseResolution turns an API resolution into a Resolution. "5m" (the default,
// also the empty string) means the unaggregated samples.
func ParseResolution(s string) (Resolution, error) {
	switch s {
	case "", "5m":
		return Raw, nil
	case "1h":
		return Hourly, nil
	case "1d":
		return Daily, nil
	}
	return "", fmt.Errorf("invalid resolution: %s. Must be 5m, 1h, or 1d", s)
}

// BucketSeconds is the expected spacing between samples at this resolution. A
// gap larger than twice it is not interpolated. sampleIntervalSec is the
// observer's configured raw spacing; zero or negative means five minutes.
func (r Resolution) BucketSeconds(sampleIntervalSec int) int {
	switch r {
	case Hourly:
		return 3600
	case Daily:
		return 86400
	}
	if sampleIntervalSec <= 0 {
		return 300
	}
	return sampleIntervalSec
}

// Metric is one observer_metrics sample. Counters are cumulative since boot.
type Metric struct {
	Timestamp   time.Time // UTC; for bucketed queries, the bucket start
	NoiseFloor  *float64
	TxAirSecs   *int64
	RxAirSecs   *int64
	RecvErrors  *int64
	BatteryMv   *int
	PacketsSent *int64
	PacketsRecv *int64
}

// MetricsSummary is one observer's noise-floor and battery summary over a window.
type MetricsSummary struct {
	ObserverID    string
	ObserverName  string
	IATA          string
	CurrentNF     *float64
	AvgNF         *float64
	MaxNF         *float64
	CurrentBattMv *int
	SampleCount   int
	Sparkline     []*float64
}

// Sample is a Metric with the rates between it and the sample before it. The
// rates are nil on the first sample, after a gap, and on a reboot sample.
type Sample struct {
	Timestamp  time.Time
	NoiseFloor *float64
	BatteryMv  *int
	// TxAirtimePct and RxAirtimePct are the share of the interval spent
	// transmitting or receiving, in percent.
	TxAirtimePct *float64
	RxAirtimePct *float64
	// RecvErrorRate is errors / (received + errors) over the interval, in percent.
	RecvErrorRate *float64
	// Reboot marks a sample where a cumulative counter went down. It becomes the
	// new baseline.
	Reboot bool
}

// Deltas turns cumulative samples (oldest first) into rates. bucketSeconds is
// the expected spacing, see Resolution.BucketSeconds; a gap larger than twice
// that, or a non-positive interval, leaves the rates nil rather than
// interpolating.
func Deltas(raw []Metric, bucketSeconds int) []Sample {
	if len(raw) == 0 {
		return nil
	}
	gapThreshold := float64(bucketSeconds) * 2.0
	out := make([]Sample, 0, len(raw))

	for i, cur := range raw {
		s := Sample{Timestamp: cur.Timestamp, NoiseFloor: cur.NoiseFloor, BatteryMv: cur.BatteryMv}
		if i == 0 {
			out = append(out, s) // first sample: no delta possible
			continue
		}
		prev := raw[i-1]

		interval := cur.Timestamp.Sub(prev.Timestamp).Seconds()
		if interval > gapThreshold || interval <= 0 {
			out = append(out, s) // gap or clock oddity: no interpolation
			continue
		}

		if decreased(cur.TxAirSecs, prev.TxAirSecs) || decreased(cur.RxAirSecs, prev.RxAirSecs) ||
			decreased(cur.RecvErrors, prev.RecvErrors) || decreased(cur.PacketsSent, prev.PacketsSent) ||
			decreased(cur.PacketsRecv, prev.PacketsRecv) {
			s.Reboot = true
			out = append(out, s)
			continue
		}

		s.TxAirtimePct = airtimePct(cur.TxAirSecs, prev.TxAirSecs, interval)
		s.RxAirtimePct = airtimePct(cur.RxAirSecs, prev.RxAirSecs, interval)
		s.RecvErrorRate = recvErrorRate(cur, prev)
		out = append(out, s)
	}
	return out
}

func decreased(cur, prev *int64) bool {
	return cur != nil && prev != nil && *cur < *prev
}

// airtimePct is the share of the interval spent transmitting or receiving,
// clamped to [0, 100] and rounded to two decimals.
func airtimePct(cur, prev *int64, intervalSecs float64) *float64 {
	if cur == nil || prev == nil {
		return nil
	}
	pct := float64(*cur-*prev) / intervalSecs * 100.0
	pct = math.Max(0, math.Min(100, pct))
	r := math.Round(pct*100) / 100
	return &r
}

// recvErrorRate is errors / (received + errors) over the interval, in percent.
func recvErrorRate(cur, prev Metric) *float64 {
	if cur.RecvErrors == nil || prev.RecvErrors == nil || cur.PacketsRecv == nil || prev.PacketsRecv == nil {
		return nil
	}
	dErr := float64(*cur.RecvErrors - *prev.RecvErrors)
	dRecv := float64(*cur.PacketsRecv - *prev.PacketsRecv)
	total := dRecv + dErr
	if total <= 0 {
		return nil
	}
	r := math.Round(dErr/total*100.0*100) / 100
	return &r
}

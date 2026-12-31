// Package observers holds what an observer is: the stations that report packets
// to CoreScope. It owns the observer record and the metadata it reports, the
// samples it stores, and the rules that read them: how long a naive-clock
// warning lasts, what a relay report means, which retention windows apply, and
// how counter samples become rates.
//
// It is a leaf: no database access. internal/database returns these types from
// its queries and the services read them.
package observers

import "time"

// Observer is one row of the observers table. It has no JSON tags: the server
// owns the wire shape.
type Observer struct {
	ID                int64
	Pubkey            string
	Name              *string
	IATA              *string
	LastSeen          time.Time
	FirstSeen         time.Time
	PacketCount       int64
	Model             *string
	Firmware          *string
	ClientVersion     *string
	Radio             *string
	BatteryMv         *int
	UptimeSecs        *int
	NoiseFloor        *float64
	LastPacketAt      *time.Time
	ClockSkewSeconds  *int64
	ClockSkewCount24h int
	ClockLastNaiveAt  *time.Time
	CanRelay          bool
	CanRelaySeen      bool
}

// Meta holds the optional hardware metadata an observer reports in its status
// message. A nil field means the observer did not send it.
type Meta struct {
	Model         *string  // e.g., L1
	Firmware      *string  // firmware version string
	ClientVersion *string  // client app version string
	Radio         *string  // radio chipset/platform string
	BatteryMv     *int     // millivolts, always integer
	UptimeSecs    *int64   // seconds, always integer
	NoiseFloor    *float64 // dBm, may have decimals
	TxAirSecs     *int     // cumulative TX seconds since boot
	RxAirSecs     *int     // cumulative RX seconds since boot
	RecvErrors    *int     // cumulative CRC/decode failures since boot
	PacketsSent   *int     // cumulative packets sent since boot
	PacketsRecv   *int     // cumulative packets received since boot
	// CanRelay reflects the firmware 1.16 /status `repeat` flag (#1290). nil
	// means the firmware did not send the field, so the caller must preserve
	// the stored value (default true). true is relay-capable (`repeat:on`);
	// false is listener-only (`repeat:off`), which excludes this observer's
	// pubkey from path-hop candidate sets.
	CanRelay *bool
}

// RelayState partitions active observers by what they have reported about
// repeating (#1290, #1624). Observers that never reported are in neither list.
type RelayState struct {
	Seen     []string // reported a repeat value (badge shown)
	NonRelay []string // subset of Seen that advertised repeat:off
}

// RelayReport is what the observer reported about repeating: nil when it never
// reported, so a client can tell "unknown" from "not a relay".
func (o Observer) RelayReport() *bool {
	if !o.CanRelaySeen {
		return nil
	}
	canRelay := o.CanRelay
	return &canRelay
}

// NaiveClockWindow is how long a recorded naive-clock skew event keeps flagging
// the observer. Decaying at read time needs no background sweep (#1478).
const NaiveClockWindow = 24 * time.Hour

// NaiveClock is an observer's zone-less local-time clock problem: it sends
// timestamps without a zone, and they are off UTC by more than the ingestor
// tolerates (#1478).
type NaiveClock struct {
	// Active is false when no event was recorded or the last one has decayed.
	Active bool
	// SkewSeconds is the signed offset of the last event: negative means the
	// observer's clock is behind UTC, positive ahead. Nil when none was stored.
	SkewSeconds *int64
	// Count24h is how many events were recorded in the last 24 hours.
	Count24h int
	// LastAt is when the last event was recorded.
	LastAt *time.Time
}

// NaiveClock reads the observer's clock problem as of now. An event older than
// NaiveClockWindow is treated as absent, so the warning clears by itself
// without anything rewriting the row.
func (o Observer) NaiveClock(now time.Time) NaiveClock {
	if o.ClockLastNaiveAt == nil || now.Sub(*o.ClockLastNaiveAt) > NaiveClockWindow {
		return NaiveClock{}
	}
	return NaiveClock{
		Active:      true,
		SkewSeconds: o.ClockSkewSeconds,
		Count24h:    o.ClockSkewCount24h,
		LastAt:      o.ClockLastNaiveAt,
	}
}

package observers

import (
	"time"
)

// Input is one observer write. Name is nil when the observer sent no
// name, which keeps the stored name; a non-nil Name is written as given, so a
// pointer to "" overwrites the stored name with a blank one.
type Input struct {
	ID        string
	Name      *string
	IATA      string
	Meta      *Meta
	LastSeen  time.Time // envelope/receive time
	IngestNow time.Time // wall clock at ingest; caps how far last_seen may advance
	// FromStatus is true for a live status message. A status message is a sign
	// of life, not a packet, so it adds 0 to packet_count (an observer first seen
	// through one starts at 0). The zero value counts one packet.
	FromStatus bool
}

// MetadataInput carries a retained status message's metadata. Name has
// the same nil-versus-blank meaning as Input.Name.
type MetadataInput struct {
	ID   string
	Name *string
	IATA string
	Meta *Meta
}

// MetricsInput is one sample to store. The optional counters are
// cumulative since boot and must fit a 32-bit integer.
type MetricsInput struct {
	ObserverID  string // observer pubkey
	Timestamp   time.Time
	NoiseFloor  *float64
	TxAirSecs   *int
	RxAirSecs   *int
	RecvErrors  *int
	BatteryMv   *int
	PacketsSent *int
	PacketsRecv *int
}

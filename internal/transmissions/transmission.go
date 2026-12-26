package transmissions

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Transmission is a message: one row of the transmissions table. A route or
// payload type that was never known is types.RouteUnknown or
// types.PayloadUnknown, which is how the database stores it.
type Transmission struct {
	ID             int64
	RawHex         string
	Hash           string
	FirstSeen      time.Time
	RouteType      types.RouteType
	PayloadType    types.PayloadType
	PayloadVersion int
	DecodedJSON    string
	// ScopeName is nil for a transmission that is not transport-scoped, the region
	// it named, or a pointer to "" when it is scoped but the region could not be
	// named.
	ScopeName  *string
	FromPubkey *string
}

// PathHop is one hop of an observation's path.
type PathHop struct {
	// Prefix is the hop as transmitted.
	Prefix string
	// ResolvedPubkey is nil when the hop is unresolved or ambiguous.
	ResolvedPubkey *string
}

// Observation is one observer's received copy of a transmission.
type Observation struct {
	ID             int64
	TransmissionID int64
	// ObserverID is the observer pubkey, empty when the observer is unknown.
	ObserverID   string
	ObserverName string
	ObserverIATA string
	Direction    string
	SNR, RSSI    *float64
	Score        *float64
	// Path is the hops in order.
	Path      []PathHop
	Timestamp time.Time
}

// HopPrefixes returns the hop prefixes in path order. It is never nil.
func (o Observation) HopPrefixes() []string {
	prefixes := make([]string, len(o.Path))
	for i, hop := range o.Path {
		prefixes[i] = hop.Prefix
	}
	return prefixes
}

package transmissions

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// ObserverReception is one observer's receipt of a transmission.
type ObserverReception struct {
	TransmissionID int64
	ObserverName   *string // nil when the observer is unknown or never sent a name
	SNR, RSSI      *float64
	ReceivedAt     time.Time
}

// ResolvedPaths holds resolved hop pubkeys fetched ahead of building API
// responses. A nil element is a hop that was not resolved.
type ResolvedPaths struct {
	ByTx  map[int64][]*string // transmission ID → its best observation's path
	ByObs map[int64][]*string // observation ID → that observation's path
}

// ObservedPath is one observation that passed through any of the given prefixes,
// with its full path (every hop prefix, in order).
type ObservedPath struct {
	ObserverPK  string
	FromPubkey  string
	PayloadType types.PayloadType
	Path        []string
	SNR         *float64
}

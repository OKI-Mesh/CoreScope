package transmissions

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

type Input struct {
	RawHex         string
	Hash           string
	RouteType      types.RouteType
	PayloadType    types.PayloadType
	PayloadVersion int
	DecodedJSON    string
	ChannelHash    string
	// ScopeName is nil for a packet that carries no scope, the region it named,
	// or a pointer to "" when it is transport-scoped but the region could not be
	// named. ScopeMatch says how the code was decided. Left empty it follows
	// ScopeName: a named region is 'unique' and "" is 'none'. A caller that knows
	// the outcome, such as the ingestor, sets it, so 'explicit-over-derived' and
	// 'ambiguous' are stored as such.
	ScopeName        *string
	ScopeMatch       scopes.Reason
	Code1            string
	Code2            string
	Advert           *nodes.Input
	ChannelEncrypted bool
}

type ObservationInput struct {
	TransmissionID int64
	ObserverIdx    *int64
	Direction      *string
	SNR            *float64
	RSSI           *float64
	Score          *float64
	PathHash       string
	Timestamp      time.Time
	RawHex         string
}

// Scope returns the region name and the match outcome to store.
func (in Input) Scope() (string, scopes.Reason) {
	if in.ScopeName == nil {
		return "", in.ScopeMatch
	}
	if in.ScopeMatch != "" {
		return *in.ScopeName, in.ScopeMatch
	}
	if *in.ScopeName == "" {
		return "", scopes.ReasonNone
	}
	return *in.ScopeName, scopes.ReasonUnique
}

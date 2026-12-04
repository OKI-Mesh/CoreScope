package nodes

import (
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

type Input struct {
	PublicKey    string
	Name         string
	Role         types.NodeRole
	Lat, Lon     *float64
	BatteryMv    *int      // telemetry the advert carried; recorded in node_history, not on the node
	TemperatureC *float64  // same
	RxTime       time.Time // envelope/receive time
	IngestNow    time.Time // wall clock; caps how far last_seen may advance
}

// Advert is what the input says about its node, as of reportedAt.
func (n Input) Advert(reportedAt time.Time) Advert {
	return Advert{
		PublicKey:  strings.ToLower(strings.TrimSpace(n.PublicKey)),
		Name:       n.Name,
		Position:   PositionOf(n.Lat, n.Lon),
		Telemetry:  Telemetry{BatteryMv: n.BatteryMv, TemperatureC: n.TemperatureC},
		ReportedAt: reportedAt,
	}
}

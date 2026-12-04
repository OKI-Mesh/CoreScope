package nodes

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Node is a row of the nodes table with its latest telemetry.
type Node struct {
	PublicKey         string
	Name              *string
	Role              *types.NodeRole
	Lat               *float64
	Lon               *float64
	LastSeen          time.Time
	FirstSeen         time.Time
	AdvertCount       int
	BatteryMv         *int
	TemperatureC      *float64
	Foreign           bool // foreign_advert: the ingestor's geo filter rejected the advert (#730)
	DefaultScope      *string
	ConfiguredScope   *string
	ConfiguredScopeAt *time.Time
}

// Position is the node's position, or nil when it has no real fix.
func (n Node) Position() *Position {
	return PositionOf(n.Lat, n.Lon)
}

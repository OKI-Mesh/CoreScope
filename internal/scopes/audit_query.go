package scopes

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// AuditQuery selects the forwarder hops to read.
type AuditQuery struct {
	Since      time.Time
	Prefixes   []string // hop prefixes to look for, any case; lowercased before matching
	MinHopLen  int
	RouteTypes []types.RouteType
}

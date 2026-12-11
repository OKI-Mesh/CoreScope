package nodes

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

type ListParams struct {
	Limit               int // <= 0 means 50
	Offset              int
	Role                string     // "" = any
	Search              string     // "" = none; case-insensitive substring of name
	Before              *time.Time // first_seen <= Before
	HeardSince          *time.Time // last_seen > HeardSince
	Regions             []string   // normalized upper-case IATA codes; empty = any region
	Sort                Sort       // unknown values fall back to last_seen
	ExcludeKeys         []string   // lowercase public keys to hide (blacklist)
	ExcludeNamePrefixes []string   // hide nodes whose name starts with any of these (#1181)
}

type RoleCounts struct {
	Repeaters  int
	Rooms      int
	Companions int
	Sensors    int
}

// Identity is the display identity of a node. Name and Role are nil when
// the column is NULL.
type Identity struct {
	Name *string
	Role *types.NodeRole
}

// PrefixMatch summarizes the nodes whose public key starts with a prefix.
// Pubkey and Name are only meaningful when Matches == 1.
type PrefixMatch struct {
	Pubkey  string
	Name    string
	Matches int
}

// Health is the minimum a node contributes to the network-health summary.
type Health struct {
	Role     types.NodeRole // "unknown" when the node has no role
	LastSeen time.Time
}

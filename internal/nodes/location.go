package nodes

import "github.com/OKI-Mesh/CoreScope/internal/types"

// Location is a node's key with where it is, as one of several queries reports it:
// ListNodePositions fills PublicKey and Position; GetNodeLocationsByKeys fills
// PublicKey, Role and Position; ListNodesForGeoPrune fills PublicKey, Name and
// Position. Position is nil when the node has no coordinates. Fields a query does
// not fill are empty.
type Location struct {
	PublicKey string
	Name      string
	Role      *types.NodeRole
	Position  *Position
}

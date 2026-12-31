package nodes

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// MultibyteCap is one node's multibyte-capability result, as computed by
// the analytics cycle. Used only by UpdateNodeMultibyteCaps.
type MultibyteCap struct {
	PublicKey string
	Sup       int32 // 1 = suspected, 2 = confirmed; 0 (unknown) is never persisted
	Evidence  string
}

type MultibyteNode struct {
	Pubkey   string
	Name     string
	Role     types.NodeRole
	LastSeen time.Time
	Sup      int
	Evidence string
}

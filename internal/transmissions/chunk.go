package transmissions

import (
	"time"
)

// ChunkQuery pages through transmissions in id order. AfterID is exclusive.
// Since is inclusive and Until is exclusive, both compared against a
// transmission's last activity (last_seen, else first_seen); a nil bound is
// open. Limit must not be negative; zero returns nothing.
type ChunkQuery struct {
	AfterID int64
	Since   *time.Time
	Until   *time.Time
	Limit   int
}

package transmissions

import (
	"time"
)

// Dropped is a packet rejected during ingest. On insert, empty strings are
// stored as NULL and ID and DroppedAt are ignored (the database assigns them).
// On read, NULL comes back as "".
type Dropped struct {
	ID           int64
	Hash         string
	RawHex       string
	Reason       string
	ObserverID   string
	ObserverName string
	NodePubkey   string
	NodeName     string
	DroppedAt    time.Time // UTC
}

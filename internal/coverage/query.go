package coverage

import (
	"time"
)

type Query struct {
	HeardKeys                      []string
	RxPubkey                       string
	Since                          *time.Time
	MinLat, MaxLat, MinLon, MaxLon float64
}

// LeaderboardSample is one reception with the best available receiver name.
type LeaderboardSample struct {
	RxPubkey string
	Name     string // node name, else companion name, else ""
	Lat, Lon float64
	HeardKey string
}

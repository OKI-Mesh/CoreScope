// Package coverage holds the rules for the RX coverage map: the hex grid that
// receptions are binned into, how one cell's receptions are summarised, and the
// bounding box the map asks about. It does no database access; the database
// returns Receptions and the server shapes Cells into its API types.
package coverage

import (
	"strconv"
	"strings"
	"time"
)

// Reception is one client reception of a directly-heard node, as read from
// client_receptions.
type Reception struct {
	Lat, Lon float64
	SNR      *float64
	RSSI     *int
	HeardKey string // directly-heard node key (2-3 byte prefix or full pubkey), lowercase
	RxAt     time.Time
}

// BBox is a latitude/longitude bounding box.
type BBox struct{ MinLat, MinLon, MaxLat, MaxLon float64 }

// ParseBBox reads "minLat,minLon,maxLat,maxLon".
func ParseBBox(s string) (BBox, bool) {
	p := strings.Split(s, ",")
	if len(p) != 4 {
		return BBox{}, false
	}
	v := make([]float64, 4)
	for i := range p {
		f, err := strconv.ParseFloat(strings.TrimSpace(p[i]), 64)
		if err != nil {
			return BBox{}, false
		}
		v[i] = f
	}
	return BBox{MinLat: v[0], MinLon: v[1], MaxLat: v[2], MaxLon: v[3]}, true
}

// HeardKeyCandidates returns the exact heard_key values that identify a node: its
// full pubkey (stored with heard_keylen 32) and the 2-byte (4 hex) and 3-byte (6
// hex) prefixes a relay logs. Matching heard_key IN (these) is sargable, so the
// (heard_key, …) composite index seeks the few matching rows instead of scanning
// the bbox (#5).
func HeardKeyCandidates(pubkey string) []string {
	pk := strings.ToLower(pubkey)
	seen := map[string]bool{}
	out := make([]string, 0, 3)
	for _, c := range []string{pk, prefixOrEmpty(pk, 6), prefixOrEmpty(pk, 4)} {
		if c != "" && !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	return out
}

func prefixOrEmpty(s string, n int) string {
	if len(s) >= n {
		return s[:n]
	}
	return ""
}

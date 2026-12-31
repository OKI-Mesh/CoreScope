// Package coverage holds the rules for the RX coverage map: the hex grid that
// receptions are binned into, how one cell's receptions are summarised, and the
// bounding box the map asks about. It does no database access; the database
// returns Receptions and the server shapes Cells into its API types.
package coverage

import (
	"math"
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

// ParseBBox reads "minLat,minLon,maxLat,maxLon". Every bound must be a finite
// number, and a minimum may not lie above its maximum. A viewport that crosses
// the antimeridian reaches the server as a minimum longitude above the maximum
// and is refused: the map asks for plain ranges. Bounds beyond the globe, which a
// map showing several copies of the world sends, are clamped to it.
func ParseBBox(s string) (BBox, bool) {
	p := strings.Split(s, ",")
	if len(p) != 4 {
		return BBox{}, false
	}
	v := make([]float64, 4)
	for i := range p {
		f, err := strconv.ParseFloat(strings.TrimSpace(p[i]), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return BBox{}, false
		}
		v[i] = f
	}
	b := BBox{MinLat: v[0], MinLon: v[1], MaxLat: v[2], MaxLon: v[3]}.Clamped()
	if b.MinLat > b.MaxLat || b.MinLon > b.MaxLon {
		return BBox{}, false
	}
	return b, true
}

// Clamped returns the box limited to latitudes -90 to 90 and longitudes -180 to 180.
func (b BBox) Clamped() BBox {
	return BBox{
		MinLat: max(b.MinLat, -90), MinLon: max(b.MinLon, -180),
		MaxLat: min(b.MaxLat, 90), MaxLon: min(b.MaxLon, 180),
	}
}

// HeardKeyCandidates returns the exact heard_key values that identify a node: its
// full pubkey (stored with heard_keylen 32), the 8-byte (16 hex) prefix a node
// answers a prefix-only discover request with (#2111), and the 2-byte (4 hex) and
// 3-byte (6 hex) prefixes a relay logs. Matching heard_key IN (these) is sargable, so the
// (heard_key, …) composite index seeks the few matching rows instead of scanning
// the bbox (#5).
func HeardKeyCandidates(pubkey string) []string {
	pk := strings.ToLower(pubkey)
	seen := map[string]bool{}
	out := make([]string, 0, 4)
	for _, c := range []string{pk, prefixOrEmpty(pk, 16), prefixOrEmpty(pk, 6), prefixOrEmpty(pk, 4)} {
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

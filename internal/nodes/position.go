package nodes

import "math"

// MoveThresholdMeters is how far a node must move from its last recorded
// position before the move is worth a history row. Smaller steps are GPS jitter.
const MoveThresholdMeters = 25.0

const earthRadiusMeters = 6371008.8

// Position is a point on the earth in degrees.
type Position struct {
	Lat float64
	Lon float64
}

// PositionOf returns the position for a latitude and longitude, or nil when
// either is missing or the pair is not a real fix: out of range, not a number,
// or (0, 0), which MeshCore uses for "no fix".
func PositionOf(lat, lon *float64) *Position {
	if lat == nil || lon == nil {
		return nil
	}
	p := Position{Lat: *lat, Lon: *lon}
	if !p.Valid() {
		return nil
	}
	return &p
}

// Valid reports whether p is a real fix.
func (p Position) Valid() bool {
	if math.IsNaN(p.Lat) || math.IsNaN(p.Lon) {
		return false
	}
	if p.Lat < -90 || p.Lat > 90 || p.Lon < -180 || p.Lon > 180 {
		return false
	}
	return !(p.Lat == 0 && p.Lon == 0)
}

// DistanceMeters is the great-circle distance from p to other.
func (p Position) DistanceMeters(other Position) float64 {
	lat1 := p.Lat * math.Pi / 180
	lat2 := other.Lat * math.Pi / 180
	dLat := lat2 - lat1
	dLon := (other.Lon - p.Lon) * math.Pi / 180
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1)*math.Cos(lat2)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * earthRadiusMeters * math.Asin(math.Min(1, math.Sqrt(a)))
}

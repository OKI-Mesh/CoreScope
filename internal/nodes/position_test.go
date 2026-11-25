package nodes_test

import (
	"math"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

func TestPositionOf(t *testing.T) {
	cases := []struct {
		name     string
		lat, lon *float64
		want     bool
	}{
		{"a real fix", ptr(39.1), ptr(-84.5), true},
		{"no latitude", nil, ptr(-84.5), false},
		{"no longitude", ptr(39.1), nil, false},
		{"zero zero means no fix", ptr(0.0), ptr(0.0), false},
		{"on the equator is a fix", ptr(0.0), ptr(-84.5), true},
		{"latitude out of range", ptr(91.0), ptr(0.0), false},
		{"longitude out of range", ptr(10.0), ptr(181.0), false},
		{"not a number", ptr(math.NaN()), ptr(10.0), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := nodes.PositionOf(c.lat, c.lon) != nil; got != c.want {
				t.Errorf("PositionOf() present = %v, want %v", got, c.want)
			}
		})
	}
}

func TestDistanceMeters(t *testing.T) {
	cincinnati := nodes.Position{Lat: 39.1031, Lon: -84.5120}
	columbus := nodes.Position{Lat: 39.9612, Lon: -82.9988}
	got := cincinnati.DistanceMeters(columbus)
	if got < 160500 || got > 161700 {
		t.Errorf("Cincinnati to Columbus = %.0f m, want about 161 km", got)
	}
	if d := cincinnati.DistanceMeters(cincinnati); d != 0 {
		t.Errorf("distance to itself = %v, want 0", d)
	}
	if a, b := cincinnati.DistanceMeters(columbus), columbus.DistanceMeters(cincinnati); math.Abs(a-b) > 1e-6 {
		t.Errorf("distance is not symmetric: %v and %v", a, b)
	}
	pole := nodes.Position{Lat: 90, Lon: 0}
	opposite := nodes.Position{Lat: -90, Lon: 0}
	if d := pole.DistanceMeters(opposite); d < 20000000 || d > 20040000 {
		t.Errorf("pole to pole = %.0f m, want about 20,015 km", d)
	}
}

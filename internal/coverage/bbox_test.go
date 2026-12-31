package coverage

import "testing"

func TestParseBBoxRefusesWhatCannotBeABox(t *testing.T) {
	for _, bad := range []string{
		"NaN,3,52,4",
		"50,NaN,52,4",
		"50,3,Inf,4",
		"50,3,52,-Inf",
		"50,3,52,+Infinity",
		"52,3,50,4",   // minimum latitude above the maximum
		"50,4.5,52,3", // minimum longitude above the maximum: the antimeridian case
		"1e999,3,52,4",
	} {
		if b, ok := ParseBBox(bad); ok {
			t.Errorf("ParseBBox(%q) = %+v, want it refused", bad, b)
		}
	}
}

func TestParseBBoxClampsBoundsBeyondTheGlobe(t *testing.T) {
	// A map showing two copies of the world asks for longitudes past 180.
	got, ok := ParseBBox("-95,-270,95,270")
	want := BBox{MinLat: -90, MinLon: -180, MaxLat: 90, MaxLon: 180}
	if !ok || got != want {
		t.Errorf("got %+v ok=%v, want %+v", got, ok, want)
	}
}

func TestParseBBoxKeepsAnEmptyBoxThatIsNotInverted(t *testing.T) {
	got, ok := ParseBBox("50,3,50,3")
	if !ok || got != (BBox{MinLat: 50, MinLon: 3, MaxLat: 50, MaxLon: 3}) {
		t.Errorf("got %+v ok=%v", got, ok)
	}
}

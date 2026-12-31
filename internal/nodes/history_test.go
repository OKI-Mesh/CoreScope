package nodes_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"
)

func ptr[T any](v T) *T { return &v }

var reportedAt = time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)

// metersNorth is the latitude offset that moves a point the given distance
// north: one degree of latitude is 111,195 m on the mean-radius sphere.
func metersNorth(base nodes.Position, meters float64) nodes.Position {
	return nodes.Position{Lat: base.Lat + meters/111194.93, Lon: base.Lon}
}

func TestAdvertEntry(t *testing.T) {
	home := nodes.Position{Lat: 39.1, Lon: -84.5}
	known := &nodes.Baseline{Name: ptr("Alpha"), Position: &home}

	cases := []struct {
		name   string
		advert nodes.Advert
		prev   *nodes.Baseline
		want   bool
	}{
		{"first advert from a node with no state", nodes.Advert{Name: "Alpha", Position: &home}, nil, true},
		{"first advert that says nothing", nodes.Advert{}, nil, false},
		{"same name and place", nodes.Advert{Name: "Alpha", Position: &home}, known, false},
		{"name differs only in case", nodes.Advert{Name: "ALPHA", Position: &home}, known, false},
		{"renamed", nodes.Advert{Name: "Beta", Position: &home}, known, true},
		{"rename by a trailing letter", nodes.Advert{Name: "Alpha2", Position: &home}, known, true},
		{"name arrives for a node that had none", nodes.Advert{Name: "Alpha"}, &nodes.Baseline{Position: &home}, true},
		{"advert without a name", nodes.Advert{Position: &home}, known, false},
		{"blank name is no name", nodes.Advert{Name: "  ", Position: &home}, known, false},
		{"moved 20 m", nodes.Advert{Name: "Alpha", Position: ptr(metersNorth(home, 20))}, known, false},
		{"moved 24 m", nodes.Advert{Name: "Alpha", Position: ptr(metersNorth(home, 24))}, known, false},
		{"moved 26 m", nodes.Advert{Name: "Alpha", Position: ptr(metersNorth(home, 26))}, known, true},
		{"moved 5 km", nodes.Advert{Name: "Alpha", Position: ptr(metersNorth(home, 5000))}, known, true},
		{"position arrives for a node that had none", nodes.Advert{Name: "Alpha", Position: &home}, &nodes.Baseline{Name: ptr("Alpha")}, true},
		{"advert without a fix", nodes.Advert{Name: "Alpha"}, known, false},
		{"battery only", nodes.Advert{Name: "Alpha", Position: &home, Telemetry: nodes.Telemetry{BatteryMv: ptr(3700)}}, known, true},
		{"temperature only", nodes.Advert{Telemetry: nodes.Telemetry{TemperatureC: ptr(21.5)}}, known, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.advert.PublicKey = "aa"
			c.advert.ReportedAt = reportedAt
			entry, got := c.advert.Entry(c.prev)
			if got != c.want {
				t.Fatalf("Entry() recorded = %v, want %v", got, c.want)
			}
			if !got {
				return
			}
			if entry.PublicKey != "aa" || !entry.ReportedAt.Equal(reportedAt) {
				t.Errorf("entry identity = %s at %v, want aa at %v", entry.PublicKey, entry.ReportedAt, reportedAt)
			}
		})
	}
}

// The entry holds everything the advert said, not only what triggered it.
func TestAdvertEntryHoldsTheFullState(t *testing.T) {
	home := nodes.Position{Lat: 39.1, Lon: -84.5}
	a := nodes.Advert{
		PublicKey: "aa", Name: "Alpha", Position: &home, ReportedAt: reportedAt,
		Telemetry: nodes.Telemetry{BatteryMv: ptr(3700), TemperatureC: ptr(21.5)},
	}
	entry, ok := a.Entry(&nodes.Baseline{Name: ptr("Alpha"), Position: &home})
	if !ok {
		t.Fatal("telemetry must record")
	}
	if entry.Name == nil || *entry.Name != "Alpha" || entry.Position == nil || *entry.Position != home ||
		entry.Telemetry.BatteryMv == nil || *entry.Telemetry.BatteryMv != 3700 ||
		entry.Telemetry.TemperatureC == nil || *entry.Telemetry.TemperatureC != 21.5 {
		t.Errorf("entry = %+v, want name, position, battery and temperature", entry)
	}

	nameless := nodes.Advert{PublicKey: "aa", Position: &home, ReportedAt: reportedAt, Telemetry: nodes.Telemetry{BatteryMv: ptr(3700)}}
	entry, ok = nameless.Entry(nil)
	if !ok || entry.Name != nil || entry.Telemetry.TemperatureC != nil {
		t.Errorf("entry = %+v ok=%v, want no name and no temperature", entry, ok)
	}
}

func TestReplayMatchesAdvertsArrivingOneByOne(t *testing.T) {
	home := nodes.Position{Lat: 39.1, Lon: -84.5}
	at := func(hour int) time.Time { return time.Date(2026, 3, 2, hour, 0, 0, 0, time.UTC) }
	adverts := []nodes.Advert{
		{PublicKey: "aa", Name: "Alpha", Position: &home, ReportedAt: at(1)},
		{PublicKey: "aa", Name: "alpha", Position: ptr(metersNorth(home, 20)), ReportedAt: at(2)},
		{PublicKey: "aa", Name: "alpha", Position: ptr(metersNorth(home, 40)), ReportedAt: at(3)},
		{PublicKey: "aa", Name: "Beta", ReportedAt: at(4)},
		{PublicKey: "aa", Name: "beta", Telemetry: nodes.Telemetry{BatteryMv: ptr(3700)}, ReportedAt: at(5)},
		{PublicKey: "aa", ReportedAt: at(6)},
	}
	entries := nodes.Replay(adverts)
	var hours []int
	for _, e := range entries {
		hours = append(hours, e.ReportedAt.Hour())
	}
	want := []int{1, 3, 4, 5}
	if len(hours) != len(want) {
		t.Fatalf("recorded hours = %v, want %v", hours, want)
	}
	for i := range want {
		if hours[i] != want[i] {
			t.Fatalf("recorded hours = %v, want %v", hours, want)
		}
	}
	if nodes.Replay(nil) != nil {
		t.Error("no adverts must give no entries")
	}
}

func TestBaselineAfterKeepsWhatTheEntryDidNotCarry(t *testing.T) {
	home := nodes.Position{Lat: 39.1, Lon: -84.5}
	var none *nodes.Baseline
	b := none.After(nodes.HistoryEntry{Name: ptr("Alpha"), Position: &home})
	if b.Name == nil || *b.Name != "Alpha" || b.Position == nil || *b.Position != home {
		t.Fatalf("baseline = %+v, want Alpha at home", b)
	}
	b = b.After(nodes.HistoryEntry{Telemetry: nodes.Telemetry{BatteryMv: ptr(3700)}})
	if b.Name == nil || *b.Name != "Alpha" || b.Position == nil || *b.Position != home {
		t.Errorf("baseline after a telemetry-only entry = %+v, want it unchanged", b)
	}
}

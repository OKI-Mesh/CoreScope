package database_test

import (
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

type historyAdvert struct {
	at          time.Time
	lat, lon    float64
	name        string
	battery     *int
	temperature *float64
}

func sendAdvert(t *testing.T, db *database.DB, key string, i int, a historyAdvert) bool {
	t.Helper()
	lat, lon := a.lat, a.lon
	_, isNew, err := db.CreateOrUpdateTransmission(t.Context(), transmissions.Input{
		Hash: fmt.Sprintf("ee%02d", i), RawHex: fmt.Sprintf("1100%02X", i), RouteType: types.RouteType(1), PayloadType: types.PayloadType(4),
		DecodedJSON: fmt.Sprintf(`{"lat":%g,"lon":%g,"name":%q}`, lat, lon, a.name),
		Advert: &nodes.Input{
			PublicKey: key, Name: a.name, Role: types.RoleRepeater, Lat: &lat, Lon: &lon,
			BatteryMv: a.battery, TemperatureC: a.temperature, RxTime: a.at, IngestNow: a.at,
		},
	}, a.at)
	if err != nil {
		t.Fatalf("advert %d: %v", i, err)
	}
	return isNew
}

func historyLine(e nodes.HistoryEntry) string {
	name, pos, battery, temp := "-", "-", "-", "-"
	if e.Name != nil {
		name = *e.Name
	}
	if e.Position != nil {
		pos = fmt.Sprintf("%.5f,%.5f", e.Position.Lat, e.Position.Lon)
	}
	if e.Telemetry.BatteryMv != nil {
		battery = fmt.Sprint(*e.Telemetry.BatteryMv)
	}
	if e.Telemetry.TemperatureC != nil {
		temp = fmt.Sprint(*e.Telemetry.TemperatureC)
	}
	return fmt.Sprintf("%s|%s|%s|%s|%s", e.ReportedAt.Format("01-02 15:04"), name, pos, battery, temp)
}

func mustHistory(t *testing.T, db *database.DB, key string) []string {
	t.Helper()
	entries, err := db.ListNodeHistory(t.Context(), key, nil)
	if err != nil {
		t.Fatal(err)
	}
	lines := make([]string, len(entries))
	for i, e := range entries {
		lines[i] = historyLine(e)
	}
	return lines
}

func equalLines(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d rows %q, want %d rows %q", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestNodeHistoryRecordsRenamesMovesAndTelemetry(t *testing.T) {
	db := dbtest.New(t)
	key := fmt.Sprintf("%064x", 0x0f01)
	at := func(day, hour int) time.Time { return time.Date(2026, 3, day, hour, 0, 0, 0, time.UTC) }

	for i, a := range []historyAdvert{
		{at: at(2, 10), lat: 39.1, lon: -84.5, name: "alpha"},
		{at: at(2, 11), lat: 39.10004, lon: -84.50004, name: "alpha"},
		{at: at(2, 12), lat: 40.2, lon: -83.1, name: "alpha"},
		{at: at(2, 13), lat: 0, lon: 0, name: "beta"},
		{at: at(3, 8), lat: 40.2, lon: -83.1, name: "Beta"},
		{at: at(3, 9), lat: 39.1, lon: -84.5, name: "beta"},
		{at: at(3, 10), lat: 39.1, lon: -84.5, name: "beta", battery: ptr(3700)},
		{at: at(3, 11), lat: 39.1, lon: -84.5, name: "beta", temperature: ptr(21.5)},
	} {
		if !sendAdvert(t, db, key, i, a) {
			t.Fatalf("advert %d was not new", i)
		}
	}

	equalLines(t, mustHistory(t, db, key), []string{
		"03-02 10:00|alpha|39.10000,-84.50000|-|-",
		"03-02 12:00|alpha|40.20000,-83.10000|-|-",
		"03-02 13:00|beta|-|-|-",
		"03-03 09:00|beta|39.10000,-84.50000|-|-",
		"03-03 10:00|beta|39.10000,-84.50000|3700|-",
		"03-03 11:00|beta|39.10000,-84.50000|-|21.5",
	})

	node, err := db.GetNodeByPubkey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if node.BatteryMv == nil || *node.BatteryMv != 3700 || node.TemperatureC == nil || *node.TemperatureC != 21.5 {
		t.Errorf("latest telemetry = %v mV and %v C, want 3700 mV from one advert and 21.5 C from a later one", node.BatteryMv, node.TemperatureC)
	}
}

// A node that creeps 20 m per advert never makes a row by one step, but the
// comparison is with its last recorded position, so the second step (40 m from
// the record) does.
func TestNodeHistoryCatchesSlowDrift(t *testing.T) {
	db := dbtest.New(t)
	key := fmt.Sprintf("%064x", 0x0f02)
	at := func(hour int) time.Time { return time.Date(2026, 3, 2, hour, 0, 0, 0, time.UTC) }
	const step = 0.00018 // 20 m of latitude

	for i, a := range []historyAdvert{
		{at: at(1), lat: 39.1, lon: -84.5, name: "drift"},
		{at: at(2), lat: 39.1 + step, lon: -84.5, name: "drift"},
		{at: at(3), lat: 39.1 + 2*step, lon: -84.5, name: "drift"},
		{at: at(4), lat: 39.1 + 3*step, lon: -84.5, name: "drift"},
		{at: at(5), lat: 39.1 + 4*step, lon: -84.5, name: "drift"},
	} {
		sendAdvert(t, db, key, i, a)
	}
	equalLines(t, mustHistory(t, db, key), []string{
		"03-02 01:00|drift|39.10000,-84.50000|-|-",
		"03-02 03:00|drift|39.10036,-84.50000|-|-",
		"03-02 05:00|drift|39.10072,-84.50000|-|-",
	})
}

func TestNodeHistoryIgnoresAnAdvertHeardAgain(t *testing.T) {
	db := dbtest.New(t)
	key := fmt.Sprintf("%064x", 0x0f03)
	first := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	a := historyAdvert{at: first, lat: 39.1, lon: -84.5, name: "alpha"}
	if !sendAdvert(t, db, key, 0, a) {
		t.Fatal("first copy must be new")
	}
	a.at = first.Add(time.Minute)
	a.lat, a.lon = 40.2, -83.1
	if sendAdvert(t, db, key, 0, a) {
		t.Fatal("same hash must not be new")
	}
	equalLines(t, mustHistory(t, db, key), []string{"03-02 10:00|alpha|39.10000,-84.50000|-|-"})
}

func TestNodeHistoryComparesAFirstHistoryRowWithTheNodeRow(t *testing.T) {
	db := dbtest.New(t)
	key := fmt.Sprintf("%064x", 0x0f04)
	seen := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	lat, lon := 39.1, -84.5
	if err := db.CreateOrUpdateNode(t.Context(), nodes.Input{
		PublicKey: key, Name: "alpha", Role: types.RoleRepeater, Lat: &lat, Lon: &lon, RxTime: seen, IngestNow: seen,
	}); err != nil {
		t.Fatal(err)
	}
	at := func(hour int) time.Time { return time.Date(2026, 3, 2, hour, 0, 0, 0, time.UTC) }
	sendAdvert(t, db, key, 0, historyAdvert{at: at(10), lat: 39.1, lon: -84.5, name: "ALPHA"})
	equalLines(t, mustHistory(t, db, key), []string{})
	sendAdvert(t, db, key, 1, historyAdvert{at: at(11), lat: 39.2, lon: -84.5, name: "alpha"})
	equalLines(t, mustHistory(t, db, key), []string{"03-02 11:00|alpha|39.20000,-84.50000|-|-"})
}

func TestNodeHistoryGoesWithTheNode(t *testing.T) {
	db := dbtest.New(t)
	key := fmt.Sprintf("%064x", 0x0f05)
	sendAdvert(t, db, key, 0, historyAdvert{at: time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC), lat: 39.1, lon: -84.5, name: "alpha"})
	if len(mustHistory(t, db, key)) != 1 {
		t.Fatal("want one history row before the delete")
	}
	if _, err := db.DeleteNodesByPubkeys(t.Context(), []string{key}); err != nil {
		t.Fatal(err)
	}
	equalLines(t, mustHistory(t, db, key), []string{})
}

func TestListNodeHistorySince(t *testing.T) {
	db := dbtest.New(t)
	key := fmt.Sprintf("%064x", 0x0f06)
	at := func(hour int) time.Time { return time.Date(2026, 3, 2, hour, 0, 0, 0, time.UTC) }
	sendAdvert(t, db, key, 0, historyAdvert{at: at(10), lat: 39.1, lon: -84.5, name: "alpha"})
	sendAdvert(t, db, key, 1, historyAdvert{at: at(12), lat: 40.2, lon: -83.1, name: "alpha"})
	since := at(11)
	entries, err := db.ListNodeHistory(t.Context(), key, &since)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !entries[0].ReportedAt.Equal(at(12)) {
		t.Errorf("entries since 11:00 = %+v, want only the 12:00 row", entries)
	}
}

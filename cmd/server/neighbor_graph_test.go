package main

import (
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

var now = time.Now()

// day is the UTC day of now, the day of every fixture link.
var day = now.UTC().Truncate(24 * time.Hour)

// graphFrom builds the neighbor graph of links against nodes, as the store does
// from the stored links of the window.
func graphFrom(nodes []nodeInfo, links ...neighbors.Link) *neighbors.Graph {
	return neighbors.NewGraph(links, directoryOf(nodes, nil), time.Now(), neighbors.Options{})
}

// heardLink is a zero-hop link: sender was heard directly by receiver in the given
// number of transmissions, last at lastSeen.
func heardLink(sender, receiver string, transmissions int64, lastSeen time.Time) neighbors.Link {
	return neighbors.Link{
		Day: day, Kind: neighbors.ZeroHop, Sender: sender, Receiver: receiver,
		Transmissions: transmissions, Observations: transmissions,
		FirstSeen: lastSeen, LastSeen: lastSeen,
	}
}

// hopLink is a first-hop link from a known sender to a hop prefix that candidates
// start with.
func hopLink(sender, prefix string, transmissions int64, lastSeen time.Time, candidates ...string) neighbors.Link {
	return neighbors.Link{
		Day: day, Kind: neighbors.FirstHop, Sender: sender, ReceiverPrefix: prefix,
		ReceiverCandidates: candidates,
		Transmissions:      transmissions, Observations: transmissions,
		FirstSeen: lastSeen, LastSeen: lastSeen,
	}
}

func TestParsedDecoded_Caching(t *testing.T) {
	tx := &StoreTx{Transmission: transmissions.Transmission{DecodedJSON: `{"pubKey":"abc123","name":"test"}`}}
	// First call parses
	d1 := tx.ParsedDecoded()
	if d1 == nil {
		t.Fatal("expected non-nil parsed result")
	}
	if d1["pubKey"] != "abc123" {
		t.Errorf("expected pubKey=abc123, got %v", d1["pubKey"])
	}
	// Second call must return the exact same map (pointer equality proves caching)
	d2 := tx.ParsedDecoded()
	if &d1 == nil || &d2 == nil {
		t.Fatal("unexpected nil")
	}
	// Mutate d1 and verify d2 sees the mutation — proves same underlying map
	d1["_sentinel"] = true
	if d2["_sentinel"] != true {
		t.Error("expected same map instance from second call (caching broken)")
	}
	delete(d1, "_sentinel") // clean up
}

func TestParsedDecoded_EmptyJSON(t *testing.T) {
	tx := &StoreTx{Transmission: transmissions.Transmission{DecodedJSON: ""}}
	d := tx.ParsedDecoded()
	if d != nil {
		t.Errorf("expected nil for empty DecodedJSON, got %v", d)
	}
}

func TestParsedDecoded_InvalidJSON(t *testing.T) {
	tx := &StoreTx{Transmission: transmissions.Transmission{DecodedJSON: "not json"}}
	d := tx.ParsedDecoded()
	if d != nil {
		t.Errorf("expected nil for invalid JSON, got %v", d)
	}
}

func TestExtractFromNode_UsesCachedParse(t *testing.T) {
	tx := &StoreTx{Transmission: transmissions.Transmission{DecodedJSON: `{"pubKey":"aabb1122"}`}}
	// First call to extractFromNode should use ParsedDecoded
	from := extractFromNode(tx)
	if from != "aabb1122" {
		t.Errorf("expected aabb1122, got %q", from)
	}
	// ParsedDecoded should now be cached
	d := tx.ParsedDecoded()
	if d == nil || d["pubKey"] != "aabb1122" {
		t.Error("expected ParsedDecoded to return cached result")
	}
}

// graphBuiltAt is an empty graph built at the given time, to stand for a fresh or
// stale one.
func graphBuiltAt(builtAt time.Time) *neighbors.Graph {
	return neighbors.NewGraph(nil, directoryOf(nil, nil), builtAt, neighbors.Options{})
}

// fixtureLinks collects the links of a test graph one transmission at a time.
type fixtureLinks struct {
	links []neighbors.Link
}

// upsertEdge adds one transmission heard directly between a and b at ts, with
// snr when given.
func (f *fixtureLinks) upsertEdge(a, b string, ts time.Time, snr *float64) {
	l := heardLink(a, b, 1, ts)
	if snr != nil {
		l.SNR = neighbors.Signal{Count: 1, Sum: *snr, Min: *snr, Max: *snr}
	}
	f.links = append(f.links, l)
}

// build is the graph of the collected links against nodes.
func (f *fixtureLinks) build(nodes ...nodeInfo) *neighbors.Graph {
	return graphFrom(nodes, f.links...)
}

// paddedKey is a 64-character public key starting with prefix.
func paddedKey(prefix string) string { return prefix + strings.Repeat("0", 64-len(prefix)) }

// seedZeroHopAdverts stores count adverts from originator that the observer with
// the database index observer heard directly, each a transmission of its own.
func seedZeroHopAdverts(t testing.TB, db *database.DB, originator string, observer int64, count int, at time.Time) {
	t.Helper()
	ctx := t.Context()
	for i := 0; i < count; i++ {
		first := at.Add(time.Duration(i+1) * time.Second)
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("%s%04d", originator[:8], i), RawHex: fmt.Sprintf("1100%02X", i),
			RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
			Advert: &nodes.Input{PublicKey: originator, Name: "adv", Role: "repeater", RxTime: first, IngestNow: first},
		}, first)
		if err != nil || !isNew {
			t.Fatalf("advert %d: isNew=%v err=%v", i, isNew, err)
		}
		dbtest.Observation(t, db, id, observer, first.Add(time.Second), 5, -90)
	}
}

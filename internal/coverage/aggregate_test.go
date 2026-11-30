package coverage

import (
	"fmt"
	"math"
	"testing"
	"time"
)

func snr(f float64) *float64 { return &f }

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

// A cell that heard more than MaxNodesPerCell distinct nodes keeps at most that
// many, with NodesTruncated set (#11).
func TestAggregateCapsNodesPerCell(t *testing.T) {
	in := make([]Reception, 0, MaxNodesPerCell+5)
	for i := 0; i < MaxNodesPerCell+5; i++ {
		in = append(in, Reception{
			Lat: 51.05, Lon: 3.72, SNR: snr(float64(-i)),
			HeardKey: fmt.Sprintf("aa%06x", i), RxAt: at("2026-06-01T10:00:00Z"),
		})
	}
	m := Aggregate(in, 9, nil)
	if len(m.Cells) != 1 {
		t.Fatalf("expected 1 cell, got %d", len(m.Cells))
	}
	c := m.Cells[0]
	if len(c.Nodes) != MaxNodesPerCell || !c.NodesTruncated {
		t.Fatalf("want %d nodes + truncated, got %d nodes truncated=%v", MaxNodesPerCell, len(c.Nodes), c.NodesTruncated)
	}
}

// A query spanning more than MaxCells cells is bounded to that many with Truncated
// set, and a smaller query is not truncated (#12).
func TestAggregateCapsCells(t *testing.T) {
	// 0.1° spacing >> a res-9 cell (~4 km), so each point lands in its own cell.
	side := 75 // 75*75 = 5625 > 5000
	in := make([]Reception, 0, side*side)
	for i := 0; i < side*side; i++ {
		in = append(in, Reception{Lat: 10.0 + float64(i/side)*0.1, Lon: 10.0 + float64(i%side)*0.1, SNR: snr(-5)})
	}
	m := Aggregate(in, 9, nil)
	if len(m.Cells) != MaxCells || !m.Truncated {
		t.Fatalf("want %d cells + truncated, got %d truncated=%v", MaxCells, len(m.Cells), m.Truncated)
	}
	for i := 1; i < len(m.Cells); i++ {
		if m.Cells[i-1].ID > m.Cells[i].ID {
			t.Fatalf("truncated cells not sorted by id at %d", i)
		}
	}
	if small := Aggregate(in[:10], 9, nil); small.Truncated {
		t.Fatal("small query should not be truncated")
	}
}

func TestAggregateKeepsTheBestSNRPerCell(t *testing.T) {
	m := Aggregate([]Reception{
		{Lat: 51.05000, Lon: 3.72000, SNR: snr(-12)},
		{Lat: 51.05001, Lon: 3.72001, SNR: snr(-6)}, // same cell, stronger
	}, 9, nil)
	if len(m.Cells) != 1 {
		t.Fatalf("expected 1 cell, got %d", len(m.Cells))
	}
	if c := m.Cells[0]; c.BestSNR == nil || *c.BestSNR != -6 || c.Count != 2 || !c.HasSignal {
		t.Fatalf("bad cell: %+v", c)
	}
	if ring := m.Cells[0].Boundary(); len(ring) != 7 {
		t.Fatalf("boundary has %d points, want 7", len(ring))
	}
}

func TestAggregateCellWithoutSignalHasNone(t *testing.T) {
	m := Aggregate([]Reception{{Lat: 51.05, Lon: 3.72}}, 9, nil)
	if len(m.Cells) != 1 || m.Cells[0].HasSignal || m.Cells[0].BestSNR != nil {
		t.Fatalf("expected one cell without signal, got %+v", m.Cells)
	}
}

// Each heard node keeps its latest SNR (by RxAt) and reception count, sorted
// strongest-first with heard-without-signal nodes last.
func TestAggregateNodeBreakdown(t *testing.T) {
	m := Aggregate([]Reception{
		// node A: two receptions; the later one has the weaker SNR -10.
		{Lat: 51.05, Lon: 3.72, SNR: snr(-4), HeardKey: "aabb", RxAt: at("2026-06-01T10:00:00Z")},
		{Lat: 51.05001, Lon: 3.72001, SNR: snr(-10), HeardKey: "aabb", RxAt: at("2026-06-02T10:00:00Z")},
		// node B: single reception, strongest latest SNR.
		{Lat: 51.05, Lon: 3.72, SNR: snr(-6), HeardKey: "ccdd", RxAt: at("2026-06-01T10:00:00Z")},
		// node C: heard without a signal metric.
		{Lat: 51.05, Lon: 3.72, HeardKey: "eeff", RxAt: at("2026-06-01T10:00:00Z")},
	}, 9, nil)
	if len(m.Cells) != 1 {
		t.Fatalf("expected 1 cell, got %d", len(m.Cells))
	}
	nodes := m.Cells[0].Nodes
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d (%+v)", len(nodes), nodes)
	}
	if nodes[0].Prefix != "ccdd" || nodes[0].SNR == nil || *nodes[0].SNR != -6 {
		t.Errorf("node[0] want ccdd@-6 (strongest), got %+v", nodes[0])
	}
	if nodes[1].Prefix != "aabb" || nodes[1].SNR == nil || *nodes[1].SNR != -10 || nodes[1].Count != 2 {
		t.Errorf("node[1] want aabb latest -10 count 2, got %+v", nodes[1])
	}
	if nodes[2].Prefix != "eeff" || nodes[2].SNR != nil {
		t.Errorf("node[2] want eeff no-signal (last), got %+v", nodes[2])
	}
}

// The same node heard under two different heard_keys (a 3-byte prefix and the full
// pubkey) collapses into one entry, with a summed count and the latest SNR, when the
// resolver maps both to one node.
func TestAggregateMergesResolvedNodes(t *testing.T) {
	in := []Reception{
		{Lat: 51.05, Lon: 3.72, SNR: snr(-4), HeardKey: "aabbcc", RxAt: at("2026-06-01T10:00:00Z")},
		{Lat: 51.05, Lon: 3.72, SNR: snr(-9), HeardKey: "aabbccdd11223344", RxAt: at("2026-06-03T10:00:00Z")},
		{Lat: 51.05, Lon: 3.72, SNR: snr(-7), HeardKey: "aabbcc", RxAt: at("2026-06-02T10:00:00Z")},
	}
	m := Aggregate(in, 9, func(string) (string, string) { return "aabbccdd11223344", "Alice" })
	if len(m.Cells) != 1 {
		t.Fatalf("expected 1 cell, got %d", len(m.Cells))
	}
	nodes := m.Cells[0].Nodes
	if len(nodes) != 1 {
		t.Fatalf("expected 1 merged node, got %d (%+v)", len(nodes), nodes)
	}
	if n := nodes[0]; n.Name != "Alice" || n.Count != 3 || n.SNR == nil || *n.SNR != -9 {
		t.Errorf("merged node want Alice count 3 latest -9, got %+v", n)
	}
}

// Cells come out sorted by id regardless of Go's randomized map iteration, so the
// payload is stable (#8).
func TestAggregateCellOrderIsDeterministic(t *testing.T) {
	m := Aggregate([]Reception{
		{Lat: 51.0, Lon: 3.0, SNR: snr(-5)},
		{Lat: 48.0, Lon: 2.0, SNR: snr(-5)},
		{Lat: 52.0, Lon: 4.0, SNR: snr(-5)},
		{Lat: 40.0, Lon: -3.0, SNR: snr(-5)},
	}, 9, nil)
	if len(m.Cells) < 2 {
		t.Fatalf("expected multiple cells, got %d", len(m.Cells))
	}
	for i := 1; i < len(m.Cells); i++ {
		if m.Cells[i-1].ID > m.Cells[i].ID {
			t.Fatalf("cells not sorted at %d: %q > %q", i, m.Cells[i-1].ID, m.Cells[i].ID)
		}
	}
}

// When two heard_keys resolve to the same node but the resolver returns different
// display names, the most specific (longest) heard_key wins regardless of order (#20).
func TestAggregateNamePrecedenceIsOrderIndependent(t *testing.T) {
	resolve := func(hk string) (string, string) {
		if hk == "aabbccdd11223344" {
			return "aabbccdd11223344", "Alice"
		}
		return "aabbccdd11223344", "AliceShortPrefix"
	}
	full := Reception{Lat: 51.05, Lon: 3.72, SNR: snr(-5), HeardKey: "aabbccdd11223344", RxAt: at("2026-06-01T10:00:00Z")}
	prefix := Reception{Lat: 51.05, Lon: 3.72, SNR: snr(-6), HeardKey: "aabbcc", RxAt: at("2026-06-02T10:00:00Z")}

	for _, order := range [][]Reception{{full, prefix}, {prefix, full}} {
		nodes := Aggregate(order, 9, resolve).Cells[0].Nodes
		if len(nodes) != 1 {
			t.Fatalf("expected 1 merged node, got %d (%+v)", len(nodes), nodes)
		}
		if nodes[0].Name != "Alice" {
			t.Fatalf("name precedence flapped with order: got %q, want Alice", nodes[0].Name)
		}
	}
}

func TestResolutionTracksZoomWithinBounds(t *testing.T) {
	// z=0 is the missing-param case.
	for zoom, want := range map[int]int{0: 3, 3: 3, 8: 8, 16: 16, 18: 18, 25: 18} {
		if got := Resolution(zoom); got != want {
			t.Fatalf("Resolution(%d)=%d, want %d", zoom, got, want)
		}
	}
}

// A hex sized for resolution res renders at a constant ~targetPx on screen at the
// corresponding zoom level, instead of the old fixed-meter buckets that were ~2px
// when zoomed out.
func TestHexSizeRendersConstantPx(t *testing.T) {
	for res := 4; res <= 16; res++ {
		px := 2 * sizeForRes(res) * math.Pow(2, float64(res)) / mercUnitsPerPixelZoom0
		if math.Abs(px-targetPx) > 0.001 {
			t.Fatalf("res %d renders %.2fpx, want %.2fpx", res, px, targetPx)
		}
		if ratio := sizeForRes(res) / sizeForRes(res+1); math.Abs(ratio-2) > 1e-9 {
			t.Fatalf("res %d→%d size ratio %.4f, want 2", res, res+1, ratio)
		}
	}
}

func TestParseBBox(t *testing.T) {
	if b, ok := ParseBBox("50, 3,52,4.5"); !ok || b != (BBox{MinLat: 50, MinLon: 3, MaxLat: 52, MaxLon: 4.5}) {
		t.Fatalf("got %+v ok=%v", b, ok)
	}
	for _, bad := range []string{"", "1,2,3", "1,2,3,4,5", "a,b,c,d"} {
		if _, ok := ParseBBox(bad); ok {
			t.Errorf("ParseBBox(%q) accepted", bad)
		}
	}
}

func TestHeardKeyCandidatesAreTheFullKeyAndItsRelayPrefixes(t *testing.T) {
	got := HeardKeyCandidates("AABBCCDD11223344")
	want := []string{"aabbccdd11223344", "aabbcc", "aabb"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	if got := HeardKeyCandidates("aabb"); len(got) != 1 || got[0] != "aabb" {
		t.Fatalf("short key: got %v, want [aabb]", got)
	}
}

package coverage

import "sort"

// MaxCells bounds the number of hex cells returned for one query. A wide bbox at
// high zoom over the 30-day window could otherwise emit multi-MB GeoJSON; when more
// cells exist the densest are kept and Map.Truncated is set (#12).
const MaxCells = 5000

// MaxNodesPerCell bounds the per-cell node breakdown (the client only renders the
// top ~10). Cell.NodesTruncated flags that more were heard than returned (#11).
const MaxNodesPerCell = 25

// Resolver maps a heard_key (2-3 byte prefix or full pubkey) to a canonical
// identity key and a display name. A unique match returns (pubkey, name) so the same
// node heard under different prefix lengths collapses into one bucket; unknown or
// ambiguous keys return (heardKey, "") and stay distinct. A nil Resolver disables
// resolution.
type Resolver func(heardKey string) (key, name string)

// Node is one directly-heard node within a cell: how many times it was heard and
// the SNR of its most recent reception.
type Node struct {
	Prefix string
	Name   string
	SNR    *float64
	Count  int
}

// Cell is the summary of every reception that fell in one hex cell.
type Cell struct {
	ID             string
	Count          int
	BestSNR        *float64
	HasSignal      bool
	Nodes          []Node
	NodesTruncated bool
}

// Boundary returns the cell's corners as a closed [lon,lat] ring, or nil if the
// cell id is malformed.
func (c Cell) Boundary() [][2]float64 { return Boundary(c.ID) }

// Map is the cells for one query.
type Map struct {
	Cells     []Cell
	Truncated bool // more than MaxCells cells existed; only the densest are kept
}

// nodeTally accumulates one node's receptions within a cell. nameKeyLen records the
// heard_key length that set the current name, so the chosen identity is the most
// specific one regardless of reception order (#20).
type nodeTally struct {
	count      int
	latest     Reception
	haveLatest bool
	name       string
	nameKeyLen int
	prefix     string
}

type cellTally struct {
	count   int
	bestSNR *float64
	hasSig  bool
	nodes   map[string]*nodeTally
}

// Aggregate bins receptions into display-resolution hex cells, keeping the best
// (max) SNR per cell. resolve (may be nil) collapses per-node receptions by resolved
// node identity. Cells are sorted by id for a deterministic payload.
func Aggregate(receptions []Reception, res int, resolve Resolver) Map {
	byCell := map[string]*cellTally{}
	for _, r := range receptions {
		id := CellAt(r.Lat, r.Lon, res)
		a := byCell[id]
		if a == nil {
			a = &cellTally{}
			byCell[id] = a
		}
		a.count++
		if r.SNR != nil {
			a.hasSig = true
			if a.bestSNR == nil || *r.SNR > *a.bestSNR {
				v := *r.SNR
				a.bestSNR = &v
			}
		}
		if r.HeardKey == "" {
			continue
		}
		if a.nodes == nil {
			a.nodes = map[string]*nodeTally{}
		}
		key, name := r.HeardKey, ""
		if resolve != nil {
			if k, n := resolve(r.HeardKey); k != "" {
				key, name = k, n
			}
		}
		na := a.nodes[key]
		if na == nil {
			na = &nodeTally{prefix: r.HeardKey}
			a.nodes[key] = na
		}
		// Lock the display identity to the MOST SPECIFIC (longest) heard_key that
		// resolved to a non-empty name, tie-broken lexicographically, so the name no
		// longer flaps with reception order (#20). A full-pubkey reception thus
		// outranks a short-prefix one for the same node.
		if name != "" && (na.name == "" || len(r.HeardKey) > na.nameKeyLen ||
			(len(r.HeardKey) == na.nameKeyLen && name < na.name)) {
			na.name = name
			na.nameKeyLen = len(r.HeardKey)
		}
		// Display-prefix fallback (shown when the name is empty): same precedence so
		// it is also order-independent.
		if len(r.HeardKey) > len(na.prefix) ||
			(len(r.HeardKey) == len(na.prefix) && r.HeardKey < na.prefix) {
			na.prefix = r.HeardKey
		}
		na.count++
		// Keep the latest SNR. The first reception always wins (no latest yet), and
		// a tie goes to the later one in input order.
		if !na.haveLatest || !r.RxAt.Before(na.latest.RxAt) {
			na.latest = r
			na.haveLatest = true
		}
	}

	out := Map{Cells: make([]Cell, 0, len(byCell))}
	for id, a := range byCell {
		if Boundary(id) == nil {
			continue
		}
		nodes, truncated := sortedNodes(a.nodes)
		out.Cells = append(out.Cells, Cell{
			ID: id, Count: a.count, BestSNR: a.bestSNR, HasSignal: a.hasSig,
			Nodes: nodes, NodesTruncated: truncated,
		})
	}
	// Bound the response: when more cells exist than MaxCells, keep the densest
	// (highest count) and flag the truncation, so a wide or zoomed-out query can't
	// emit unbounded multi-MB GeoJSON (#12).
	if len(out.Cells) > MaxCells {
		sort.Slice(out.Cells, func(i, j int) bool {
			if out.Cells[i].Count != out.Cells[j].Count {
				return out.Cells[i].Count > out.Cells[j].Count // densest first
			}
			return out.Cells[i].ID < out.Cells[j].ID // deterministic tie-break
		})
		out.Cells = out.Cells[:MaxCells]
		out.Truncated = true
	}
	// Map iteration is randomized, so sort by id for a stable ETag/caching and a
	// non-flaky "first feature" in e2e (#8).
	sort.Slice(out.Cells, func(i, j int) bool { return out.Cells[i].ID < out.Cells[j].ID })
	return out
}

// sortedNodes flattens the per-node tallies into a slice sorted by latest SNR
// descending (nodes heard without a signal sort last), tie-broken by count then
// prefix for a stable order. The slice is capped at MaxNodesPerCell; truncated
// reports whether more nodes were heard in the cell than returned (#11).
func sortedNodes(m map[string]*nodeTally) (nodes []Node, truncated bool) {
	out := make([]Node, 0, len(m))
	for _, na := range m {
		out = append(out, Node{Prefix: na.prefix, Name: na.name, SNR: na.latest.SNR, Count: na.count})
	}
	sort.Slice(out, func(i, j int) bool {
		si, sj := out[i].SNR, out[j].SNR
		if (si == nil) != (sj == nil) {
			return si != nil // signal before no-signal
		}
		if si != nil && *si != *sj {
			return *si > *sj
		}
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Prefix < out[j].Prefix
	})
	if len(out) > MaxNodesPerCell {
		return out[:MaxNodesPerCell], true
	}
	return out, false
}

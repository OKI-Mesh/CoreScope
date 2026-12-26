package nodes

import (
	"strings"
	"time"
)

// Telemetry is what a sensor or repeater reports about itself in an advert.
type Telemetry struct {
	BatteryMv    *int
	TemperatureC *float64
}

// Present reports whether the advert carried any telemetry.
func (t Telemetry) Present() bool {
	return t.BatteryMv != nil || t.TemperatureC != nil
}

// Advert is what one ADVERT says about its node.
type Advert struct {
	PublicKey  string
	Name       string
	Position   *Position
	Telemetry  Telemetry
	ReportedAt time.Time // first_seen of the advert's transmission
}

// Baseline is what an advert is compared with: the node's last recorded name
// and position. A nil field means the node has none yet.
type Baseline struct {
	Name     *string
	Position *Position
}

// HistoryEntry is one node_history row: the full state one advert reported.
// A field is nil when that advert did not carry it.
type HistoryEntry struct {
	PublicKey  string
	ReportedAt time.Time
	Name       *string
	Position   *Position
	Telemetry  Telemetry
}

func (a Advert) hasName() bool {
	return strings.TrimSpace(a.Name) != ""
}

func (a Advert) hasContent() bool {
	return a.hasName() || a.Position != nil || a.Telemetry.Present()
}

// Entry returns the history row for the advert, and false when the advert is not
// worth one. prev is nil for a node with no recorded state. An advert is worth a
// row when it carries telemetry, or its name differs from the last one ignoring
// case, or it is more than MoveThresholdMeters from the last recorded position,
// or the node has no state yet.
func (a Advert) Entry(prev *Baseline) (HistoryEntry, bool) {
	if !a.hasContent() || !a.records(prev) {
		return HistoryEntry{}, false
	}
	entry := HistoryEntry{
		PublicKey:  a.PublicKey,
		ReportedAt: a.ReportedAt,
		Position:   a.Position,
		Telemetry:  a.Telemetry,
	}
	if a.hasName() {
		name := a.Name
		entry.Name = &name
	}
	return entry, true
}

func (a Advert) records(prev *Baseline) bool {
	if a.Telemetry.Present() || prev == nil {
		return true
	}
	if a.hasName() && (prev.Name == nil || !strings.EqualFold(*prev.Name, a.Name)) {
		return true
	}
	if a.Position != nil && (prev.Position == nil || a.Position.DistanceMeters(*prev.Position) > MoveThresholdMeters) {
		return true
	}
	return false
}

// After is the baseline once the entry is recorded: the entry's name and
// position replace the baseline's when it carries them, and the baseline keeps
// its own for a field the entry did not carry.
func (b *Baseline) After(e HistoryEntry) *Baseline {
	next := Baseline{}
	if b != nil {
		next = *b
	}
	if e.Name != nil {
		next.Name = e.Name
	}
	if e.Position != nil {
		next.Position = e.Position
	}
	return &next
}

// Replay returns the history entries a node's adverts would have produced as
// they arrived, oldest first. The node starts with no recorded state, so its
// first advert that says anything is recorded. adverts must be one node's, in
// arrival order.
func Replay(adverts []Advert) []HistoryEntry {
	var entries []HistoryEntry
	var baseline *Baseline
	for _, a := range adverts {
		entry, ok := a.Entry(baseline)
		if !ok {
			continue
		}
		entries = append(entries, entry)
		baseline = baseline.After(entry)
	}
	return entries
}

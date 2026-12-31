package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/dbconn"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

// Store wraps the database for packet ingestion.
type Store struct {
	db    *database.DB
	Stats IngestStats

	sampleIntervalSec int
	backfillWg        sync.WaitGroup

	// resolver names the node each hop of a path stands for, from the nodes and
	// the stored neighbor links of the latest refresh (RefreshResolver).
	resolver atomic.Pointer[neighbors.Resolver]

	// neighborSettings and pathTrust shape the graph the resolver is built from.
	// Both are set once at startup (SetNeighborSettings); nil means defaults.
	neighborSettings *neighbors.Settings
	pathTrust        *packetpath.TrustConfig

	// activeWindow is how recently a node must have been heard to be a candidate
	// for a hop. Zero means every node is (SetActiveWindow).
	activeWindow time.Duration

	// relayTouched is the debounce map for touchRelayNodes:
	// pubkey -> rxTime of the last last_seen write (#1598). Touched only on the ingest
	// buffer worker (every InsertTransmission call runs there), so it needs no lock.
	relayTouched map[string]time.Time

	// shifted remembers recent payloads to spot a frame whose path-length byte
	// was corrupted (#2569). It has its own lock.
	shifted *packetpath.ShiftedCopies
}

// relayTouchDebounce is the minimum interval between two last_seen writes
// for the same relay node. A backbone repeater appears in thousands of
// paths per hour; without this the ingest path would issue one UPDATE per
// observation for no added freshness.
const relayTouchDebounce = 5 * time.Minute

// relayTouchedMaxEntries caps the debounce map. One entry per node ever
// seen relaying — ~10^3-10^4 on real deployments — but a long-lived
// process on a large mesh should not grow it without bound. On overflow
// we drop entries older than two debounce windows, which can only cause
// an extra UPDATE, never a missed one.
const relayTouchedMaxEntries = 50000

// OpenStore connects to Postgres with the default sample interval. The schema
// must already be migrated (cmd/migrate).
func OpenStore(ctx context.Context, connStr string) (*Store, error) {
	return OpenStoreWithInterval(ctx, connStr, 300)
}

// OpenStoreWithInterval connects to Postgres with a configurable sample
// interval.
func OpenStoreWithInterval(ctx context.Context, connStr string, sampleIntervalSec int) (*Store, error) {
	dbConn, err := dbconn.OpenReadWrite(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	db := database.New(dbConn)

	s := &Store{
		db:                db,
		sampleIntervalSec: sampleIntervalSec,
		shifted:           packetpath.NewShiftedCopies(packetpath.ShiftedCapacity),
	}
	return s, nil
}

// Close waits for the backfills to finish and closes the connection pool.
func (s *Store) Close() error {
	s.backfillWg.Wait()
	s.db.Close()
	return nil
}

// RoundToInterval rounds a time to the nearest sample interval boundary.
func RoundToInterval(t time.Time, intervalSec int) time.Time {
	if intervalSec <= 0 {
		intervalSec = 300
	}
	epoch := t.Unix()
	half := int64(intervalSec) / 2
	rounded := ((epoch + half) / int64(intervalSec)) * int64(intervalSec)
	return time.Unix(rounded, 0).UTC()
}

// MetricsData holds the fields to insert into observer_metrics.
type MetricsData struct {
	ObserverID  string
	NoiseFloor  *float64
	TxAirSecs   *int
	RxAirSecs   *int
	RecvErrors  *int
	BatteryMv   *int
	PacketsSent *int
	PacketsRecv *int
}

// LogStats logs current operational metrics.
func (s *Store) LogStats() {
	log.Printf("[stats] tx_inserted=%d tx_dupes=%d obs_inserted=%d node_upserts=%d observer_upserts=%d write_errors=%d sig_drops=%d",
		s.Stats.TransmissionsInserted.Load(),
		s.Stats.DuplicateTransmissions.Load(),
		s.Stats.ObservationsInserted.Load(),
		s.Stats.NodeUpserts.Load(),
		s.Stats.ObserverUpserts.Load(),
		s.Stats.WriteErrors.Load(),
		s.Stats.SignatureDrops.Load(),
	)
}

// compactRelayTouched drops debounce entries older than two windows.
// Not safe for concurrent use: see relayTouched.
func (s *Store) compactRelayTouched(now time.Time) {
	cutoff := now.Add(-2 * relayTouchDebounce)
	for pk, t := range s.relayTouched {
		if t.Before(cutoff) {
			delete(s.relayTouched, pk)
		}
	}
}

// scopeNameForDB encodes PacketData scope semantics for DB storage:
// non-transport-scoped → nil (SQL NULL); transport-scoped → pointer to ScopeName
// ("" when no region was named, "#name" for a matched one).
func scopeNameForDB(data *PacketData) *string {
	if !data.IsTransportScoped {
		return nil
	}
	s := data.ScopeName
	return &s
}

// normalizeScopeList canonicalises the comma-separated region-scope string an
// observer reports for a node, so configured_scope is directly comparable with
// default_scope instead of only looking similar (#1865, raised by @cwichura).
//
// The OTA scope query returns bare region names ("dk,eu,dk-aarhus"), while
// everything else in CoreScope carries the leading "#": every stored
// default_scope value on a live 1425-node instance starts with one (361 of
// 361), and the hashRegions/hashChannels config paths already prefix a missing
// "#" before deriving the channel key from it (main.go). The "#" is therefore
// part of the region's name here, not decoration, so a bare "dk" and a stored
// "#dk" are the same region and must be written the same way.
//
// Rules, in order: entries are trimmed; empty entries are dropped; "*" is a
// wildcard rather than a region name and is passed through untouched; anything
// else gains a leading "#" if it lacks one. Order is preserved and duplicates
// are NOT collapsed, because the observer's ordering carries meaning we do not
// interpret here. Case is left alone: region keys are derived as
// sha256("#name"), so folding case would silently retarget a scope.
//
// An empty or all-empty input returns an empty slice, which is stored as a valid
// "responded, no scopes configured" statement.
func normalizeScopeList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if p != "*" && !strings.HasPrefix(p, "#") {
			p = "#" + p
		}
		out = append(out, p)
	}
	return out
}

// MQTTPacketMessage is the JSON payload from an MQTT raw packet message.
type MQTTPacketMessage struct {
	Raw       string   `json:"raw"`
	SNR       *float64 `json:"SNR"`
	RSSI      *float64 `json:"RSSI"`
	Score     *float64 `json:"score"`
	Direction *string  `json:"direction"`
	Origin    string   `json:"origin"`
	Region    string   `json:"region,omitempty"` // optional region override (#788)
}

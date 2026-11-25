package main

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestRankDeclaredRegionsPrefersWidelyDeclared(t *testing.T) {
	// The cap must drop the long tail of one-off local names, never a region
	// half the network declares. On live data "be" is declared by 127
	// repeaters and "behss" by 3.
	stats := []declaredRegionStat{
		{Name: "behss", Declarers: 3, LastSeen: time.Date(2026, 9, 7, 10, 0, 0, 0, time.UTC)},
		{Name: "be", Declarers: 127, LastSeen: time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)},
		{Name: "sol3", Declarers: 1, LastSeen: time.Date(2026, 9, 7, 11, 0, 0, 0, time.UTC)},
	}
	got := rankDeclaredRegions(stats, 2)
	want := []string{"be", "behss"}
	if len(got) != len(want) {
		t.Fatalf("rankDeclaredRegions = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rankDeclaredRegions = %v, want %v — declarer count must dominate recency", got, want)
		}
	}
}

func TestRankDeclaredRegionsIsDeterministic(t *testing.T) {
	// Equal declarer counts and equal timestamps must still produce a stable
	// order, or the derived tier churns between refreshes and the add/drop
	// logging becomes noise.
	stats := []declaredRegionStat{
		{Name: "zz", Declarers: 2, LastSeen: time.Date(2026, 9, 7, 10, 0, 0, 0, time.UTC)},
		{Name: "aa", Declarers: 2, LastSeen: time.Date(2026, 9, 7, 10, 0, 0, 0, time.UTC)},
	}
	for i := 0; i < 20; i++ {
		got := rankDeclaredRegions(stats, 10)
		if got[0] != "aa" || got[1] != "zz" {
			t.Fatalf("run %d: rankDeclaredRegions = %v, want [aa zz]", i, got)
		}
	}
}

func TestRankDeclaredRegionsBreaksTiesOnRecency(t *testing.T) {
	stats := []declaredRegionStat{
		{Name: "old", Declarers: 2, LastSeen: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Name: "new", Declarers: 2, LastSeen: time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC)},
	}
	got := rankDeclaredRegions(stats, 1)
	if len(got) != 1 || got[0] != "new" {
		t.Fatalf("rankDeclaredRegions = %v, want [new] — equal declarers break on recency", got)
	}
}

func TestRankDeclaredRegionsDropsUnacceptableNames(t *testing.T) {
	stats := []declaredRegionStat{
		{Name: "be", Declarers: 5, LastSeen: time.Date(2026, 9, 7, 10, 0, 0, 0, time.UTC)},
		{Name: "b,ad", Declarers: 99, LastSeen: time.Date(2026, 9, 7, 10, 0, 0, 0, time.UTC)},
	}
	got := rankDeclaredRegions(stats, 10)
	if len(got) != 1 || got[0] != "be" {
		t.Fatalf("rankDeclaredRegions = %v, want [be] — a name with a comma cannot survive a comma-separated column, however widely declared", got)
	}
}

func TestRegionKeySetConfiguredOnlyWhenDisabled(t *testing.T) {
	// Derivation off: the keys must be exactly what hashRegions configured, and
	// refreshDerived must be a no-op rather than a quiet opt-in.
	cfg := &Config{HashRegions: []string{"#be"}}
	set := newRegionKeySet(cfg)
	set.refreshDerived([]string{"behss", "fm-112"})

	keys := set.snapshot()
	if keys.Len() != 1 {
		t.Fatalf("Len = %d, want 1 — refreshDerived must not add keys when disabled", keys.Len())
	}
	if !keys.Has("#be") {
		t.Error("want the configured #be key present")
	}
	if !keys.Configured("#be") {
		t.Error("Configured(#be) = false, want true")
	}
}

func TestRegionKeySetMergesDerivedWhenEnabled(t *testing.T) {
	cfg := &Config{
		HashRegions:    []string{"#be"},
		AutoRegionKeys: &AutoRegionKeysConfig{Enabled: true},
	}
	set := newRegionKeySet(cfg)
	set.refreshDerived([]string{"behss", "be"}) // "be" duplicates the configured key

	keys := set.snapshot()
	if keys.Len() != 2 {
		t.Fatalf("Len = %d, want 2 (#be configured + #behss derived), got keys %v", keys.Len(), keys.Names())
	}
	if !keys.Has("#behss") {
		t.Errorf("want the derived #behss key present, got %v", keys.Names())
	}
	if keys.Configured("#behss") {
		t.Error("Configured(#behss) = true, want false — a derived key is not operator config")
	}
	if !keys.Configured("#be") {
		t.Error("Configured(#be) = false, want true — a configured key must not be demoted by a duplicate declaration")
	}
}

func TestRegionKeySetRefreshReplacesRatherThanAccumulates(t *testing.T) {
	// A region that stops being declared must leave the derived tier, or the
	// key set only ever grows and the cap stops meaning anything.
	cfg := &Config{AutoRegionKeys: &AutoRegionKeysConfig{Enabled: true}}
	set := newRegionKeySet(cfg)
	set.refreshDerived([]string{"aa"})
	set.refreshDerived([]string{"bb"})

	keys := set.snapshot()
	if keys.Has("#aa") {
		t.Error("want #aa gone after a refresh that no longer lists it")
	}
	if !keys.Has("#bb") {
		t.Error("want #bb present after the refresh that lists it")
	}
}

func TestRegionKeySetSnapshotIsStable(t *testing.T) {
	// Keys handed to a packet must not change under it mid-match.
	cfg := &Config{AutoRegionKeys: &AutoRegionKeysConfig{Enabled: true}}
	set := newRegionKeySet(cfg)
	set.refreshDerived([]string{"aa"})
	held := set.snapshot()
	set.refreshDerived([]string{"bb"})

	if !held.Has("#aa") {
		t.Error("the held keys lost #aa — a snapshot must be immutable, not an alias of live state")
	}
}

func TestDeclaredRegionSourcesAggregatesLatestAnswerPerTarget(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	// Two answers from the same target: only the newer one counts, exactly as
	// CurrentDeclaredRegions orders (by observed_at, never ingested_at - a
	// drive buffered offline can arrive days late).
	insertDeclaredRegions(t, store, "aa"+strings.Repeat("11", 31), "2026-09-01T00:00:00Z", "be,old")
	insertDeclaredRegions(t, store, "aa"+strings.Repeat("11", 31), "2026-09-07T00:00:00Z", "be,new")
	insertDeclaredRegions(t, store, "bb"+strings.Repeat("22", 31), "2026-09-05T00:00:00Z", "be")

	stats, err := store.declaredRegionSources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]declaredRegionStat{}
	for _, s := range stats {
		byName[s.Name] = s
	}
	if got := byName["be"].Declarers; got != 2 {
		t.Errorf("be declarers = %d, want 2", got)
	}
	if got := byName["be"].LastSeen; got != time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC) {
		t.Errorf("be lastSeen = %q, want the greatest observed_at", got)
	}
	if _, ok := byName["old"]; ok {
		t.Error("want the superseded answer's region gone - only the latest answer per target counts")
	}
	if got := byName["new"].Declarers; got != 1 {
		t.Errorf("new declarers = %d, want 1", got)
	}
}

func TestDeclaredRegionSourcesIgnoresWildcard(t *testing.T) {
	// '*' is the wildcard, not a region name. Deriving a key for it would add
	// a permanent no-op entry to the cap on nearly every deployment.
	store := newTestStore(t)
	ctx := t.Context()
	insertDeclaredRegions(t, store, "cc"+strings.Repeat("33", 31), "2026-09-07T00:00:00Z", "*,be")
	stats, err := store.declaredRegionSources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range stats {
		if s.Name == "*" {
			t.Error("want '*' excluded - it is the wildcard, not a region")
		}
	}
	if len(stats) != 1 {
		t.Errorf("stats = %+v, want just be", stats)
	}
}

// insertDeclaredRegions seeds one node_declared_regions answer. The table is
// part of the schema but empty by default, so a test that wants the source has
// to fill it.
func insertDeclaredRegions(t *testing.T, s *Store, target, observedAt, regionsCSV string) {
	t.Helper()
	count := dbtest.Exec(t, s.db, `INSERT INTO node_declared_regions (target, source, rx_pubkey, observed_at, ingested_at, regions, truncated)
	 VALUES ($1, 'client', 'rx', $2, $3, string_to_array($4, ','), FALSE)`, target, observedAt, observedAt, regionsCSV)
	if count != 1 {
		t.Fatalf("expected 1 row to be inserted, got %d", count)
	}
}

func TestRefreshFromStoreIsNoOpWhenDisabled(t *testing.T) {
	store := newTestStore(t)
	insertDeclaredRegions(t, store, "aa"+strings.Repeat("11", 31), "2026-09-07T00:00:00Z", "behss")
	ctx := t.Context()

	cfg := &Config{HashRegions: []string{"#be"}} // autoRegionKeys absent
	set := newRegionKeySet(cfg)
	before := set.snapshot().Len()
	set.refreshFromStore(ctx, store)

	if got := set.snapshot().Len(); got != before {
		t.Errorf("key count %d -> %d with autoRegionKeys off, want unchanged", before, got)
	}
	if set.snapshot().Has("#behss") {
		t.Error("a declared name became a key with the feature disabled - this is the safety property the default-off promise rests on")
	}
}

func TestRefreshFromStoreDerivesWhenEnabled(t *testing.T) {
	store := newTestStore(t)
	insertDeclaredRegions(t, store, "aa"+strings.Repeat("11", 31), "2026-09-07T00:00:00Z", "behss,fm-112")

	cfg := &Config{HashRegions: []string{"#be"}, AutoRegionKeys: &AutoRegionKeysConfig{Enabled: true}}
	set := newRegionKeySet(cfg)
	ctx := t.Context()
	set.refreshFromStore(ctx, store)

	keys := set.snapshot()
	for _, want := range []string{"#be", "#behss", "#fm-112"} {
		if !keys.Has(want) {
			t.Errorf("want %s in force, got %v", want, keys.Names())
		}
	}
	if !keys.Configured("#be") || keys.Configured("#behss") {
		t.Error("tiers crossed: #be must stay explicit, #behss must be derived")
	}
}

func TestRefreshFromStoreHonoursTheCap(t *testing.T) {
	store := newTestStore(t)
	// Three names, one declared twice so the ranking is not a coin flip.
	insertDeclaredRegions(t, store, "aa"+strings.Repeat("11", 31), "2026-09-07T00:00:00Z", "wide,narrow1")
	insertDeclaredRegions(t, store, "bb"+strings.Repeat("22", 31), "2026-09-07T00:00:00Z", "wide,narrow2")

	cfg := &Config{AutoRegionKeys: &AutoRegionKeysConfig{Enabled: true, MaxDerived: 1}}
	set := newRegionKeySet(cfg)
	ctx := t.Context()
	set.refreshFromStore(ctx, store)

	keys := set.snapshot()
	if keys.Len() != 1 {
		t.Fatalf("keys = %v, want exactly 1 under maxDerived=1", keys.Names())
	}
	if !keys.Has("#wide") {
		t.Errorf("keys = %v, want the twice-declared name kept, not a one-off", keys.Names())
	}
}

// TestRegionKeySetConcurrentRefreshAndMatch drives the shape the type exists
// for and that nothing else in this suite produces: ingest goroutines naming
// packets while the refresh ticker swaps the key set underneath them.
//
// It is written for `go test -race`. Run without it, it asserts only that the
// explicit tier keeps naming its packet across 200 swaps, which is worth
// little; run with it, the detector sees every unsynchronised read of the
// snapshot that a real refresh would expose. Until this existed, a race run of
// this package proved nothing about regionKeySet, because refreshDerived and
// match were never called concurrently anywhere in it — the absence of a
// finding was the absence of an experiment.
//
// The final assertion holds regardless of what the churn derives: a derived key
// colliding with #be on this payload resolves to the explicit key by tier 2,
// and #be is the only explicit key here, so there is no second explicit
// candidate that could make the answer ambiguous.
func TestRegionKeySetConcurrentRefreshAndMatch(t *testing.T) {
	const explicitName types.RegionName = "#be"
	payload := []byte{0x11, 0x22, 0x33, 0x44}
	code1 := scopes.KeyFor(explicitName).Code(5, payload).String()

	set := newRegionKeySet(&Config{
		HashRegions:    []string{string(explicitName)},
		AutoRegionKeys: &AutoRegionKeysConfig{Enabled: true},
	})

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// snapshot() then match() is exactly the ingest hot path:
				// one atomic load, then reads of the maps it points at.
				if got := set.snapshot().Decide(5, payload, code1); got.Name != "#"+explicitName.Key() && got.Reason != scopes.ReasonAmbiguous {
					// Reported rather than fataled: t.Fatalf from a
					// non-test goroutine is undefined behaviour.
					t.Errorf("match during refresh returned %q (%s), want %q", got.Name, got.Reason, explicitName.Key())
					return
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(stop)
		for i := 0; i < 200; i++ {
			// A different derived set each time, so every iteration really
			// builds and swaps a new snapshot rather than reusing one.
			set.refreshDerived([]string{fmt.Sprintf("r%03d", i%7), fmt.Sprintf("q%03d", i)})
		}
	}()

	wg.Wait()

	if got := set.snapshot().Decide(5, payload, code1); got.Name != "#"+explicitName.Key() {
		t.Errorf("after 200 refreshes match = %q (%s), want %q — the explicit tier must survive every swap",
			got.Name, got.Reason, "#"+explicitName.Key())
	}
}

// TestDeclaredRegionSourcesReadsConfiguredScope is the upstream-native source:
// nodes.configured_scope, written by the observer /neighbors ingestion. It is
// the only source a stock install has, so a derived tier that read only the
// optional table would be permanently empty here.
//
// The stored form carries the leading "#" (normalizeScopeList puts it there),
// which is exactly the spelling regionNameAcceptable has to accept.
func TestDeclaredRegionSourcesReadsConfiguredScope(t *testing.T) {
	store := newTestStore(t)
	seedNodeWithConfiguredScope(t, store, "aa"+strings.Repeat("11", 31), "#be,#nl-li,*", time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC))
	seedNodeWithConfiguredScope(t, store, "bb"+strings.Repeat("22", 31), "#be", time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC))

	stats, err := store.declaredRegionSources(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]declaredRegionStat{}
	for _, s := range stats {
		byName[s.Name] = s
	}
	if got := byName["be"].Declarers; got != 2 {
		t.Errorf("be declarers = %d, want 2 — both nodes declare it", got)
	}
	if want, got := time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC), byName["be"].LastSeen; !got.Equal(want) {
		t.Errorf("be lastSeen = %v, want %v, the newer of the two answers", got, want)
	}
	if got := byName["nl-li"].Declarers; got != 1 {
		t.Errorf("nl-li declarers = %d, want 1", got)
	}
	for name := range byName {
		if name == "*" || strings.HasPrefix(name, "#") {
			t.Errorf("stat named %q: want bare names with the wildcard excluded — '*' is not a region and nearly every node declares it", name)
		}
	}
}

// TestDeclaredRegionSourcesMergesBothSources: an instance that has both the
// column and the optional table must see a name declared in either, and count
// a node once per name rather than once per source.
func TestDeclaredRegionSourcesCountsSpellingsOfOneRegionOnce(t *testing.T) {
	store := newTestStore(t)
	seedNodeWithConfiguredScope(t, store, "aa"+strings.Repeat("11", 31), "#be", time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC))
	seedNodeWithConfiguredScope(t, store, "bb"+strings.Repeat("22", 31), "be", time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC))
	seedNodeWithConfiguredScope(t, store, "cc"+strings.Repeat("33", 31), "#be,be", time.Date(2026, 9, 9, 0, 0, 0, 0, time.UTC))
	seedNodeWithConfiguredScope(t, store, "dd"+strings.Repeat("44", 31), "#BE", time.Date(2026, 9, 10, 0, 0, 0, 0, time.UTC))

	stats, err := store.declaredRegionSources(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]declaredRegionStat{}
	for _, s := range stats {
		byName[s.Name] = s
	}
	if len(byName) != 2 {
		t.Fatalf("want 2 regions (be and BE), got %+v", stats)
	}
	if got := byName["be"].Declarers; got != 3 {
		t.Errorf("be declarers = %d, want 3: #be, be, and a node that declares both spellings counts once", got)
	}
	if got := byName["BE"].Declarers; got != 1 {
		t.Errorf("BE declarers = %d, want 1: region names are case sensitive", got)
	}
}

// seedNodeWithConfiguredScope writes one node with a confirmed scope list, the
// shape handleNeighborsReport produces.
func seedNodeWithConfiguredScope(t *testing.T, s *Store, pubkey string, scopes string, at time.Time) {
	t.Helper()
	dbtest.Node(t, s.db, pubkey, "", "", dbtest.Ago(0))
	if err := s.db.UpsertNeighborsReportRegions(t.Context(), pubkey, "test-observer", normalizeScopeList(scopes), at, at); err != nil {
		t.Fatalf("seed configured_scope: %v", err)
	}
}

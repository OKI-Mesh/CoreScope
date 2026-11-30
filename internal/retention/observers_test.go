package retention

import (
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// inactiveObserver creates an observer last heard daysAgo days before now and
// marks it inactive, as the stale step does. It returns the observer's id.
func inactiveObserver(t *testing.T, db *database.DB, pubkey string, now time.Time, daysAgo int) int64 {
	t.Helper()
	at := now.AddDate(0, 0, -daysAgo)
	id := dbtest.Observer(t, db, pubkey, pubkey, "LAX", at, at)
	if err := db.MarkObserverInactive(t.Context(), pubkey); err != nil {
		t.Fatal(err)
	}
	return id
}

func observerExists(t *testing.T, db *database.DB, pubkey string) bool {
	t.Helper()
	return dbtest.CountWhere(t, db, "observers", "pubkey = $1", pubkey) > 0
}

func TestPruneHidesSilentObserversAndDeletesTheirMetrics(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	dbtest.Observer(t, db, "obs-old", "OldObserver", "LAX", now.AddDate(0, 0, -30), now.AddDate(0, 0, -30))
	dbtest.Observer(t, db, "obs-new", "NewObserver", "NYC", now, now)
	// The prune deletes the metrics of the observers it hides.
	for _, pubkey := range []string{"obs-old", "obs-new"} {
		noise := -110.0
		if err := db.CreateOrUpdateObserverMetrics(ctx, observers.MetricsInput{ObserverID: pubkey, Timestamp: now, NoiseFloor: &noise}); err != nil {
			t.Fatal(err)
		}
	}
	policy := Policy{Observers: observers.NewRetention(14, 0)}

	res, err := policy.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversInactive != 1 || res.ObserverMetrics != 1 {
		t.Errorf("result = %+v, want 1 observer hidden and 1 metric deleted", res)
	}

	// A soft delete: both rows are still there.
	if n := dbtest.CountRows(t, db, "observers"); n != 2 {
		t.Errorf("observers = %d, want 2 (hiding keeps the row)", n)
	}
	if n := dbtest.CountWhere(t, db, "observers", "pubkey = $1 AND inactive", "obs-old"); n != 1 {
		t.Error("obs-old should be inactive")
	}
	if n := dbtest.CountWhere(t, db, "observers", "pubkey = $1 AND NOT inactive", "obs-new"); n != 1 {
		t.Error("obs-new should stay active")
	}
	if n := dbtest.CountWhere(t, db, "observer_metrics", "observer_id = $1", "obs-old"); n != 0 {
		t.Errorf("obs-old metrics = %d, want 0 once hidden", n)
	}
	if n := dbtest.CountWhere(t, db, "observer_metrics", "observer_id = $1", "obs-new"); n != 1 {
		t.Errorf("obs-new metrics = %d, want 1", n)
	}

	// Idempotent: obs-old is already inactive, so a second run changes nothing.
	again, err := policy.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if again.ObserversInactive != 0 || again.ObserverMetrics != 0 {
		t.Errorf("second run = %+v, want nothing", again)
	}
}

func TestPruneKeepsSilentObserversWhenTheWindowSaysForever(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	at := now.AddDate(0, 0, -365)
	dbtest.Observer(t, db, "obs-ancient", "AncientObserver", "LAX", at, at)

	res, err := Policy{Observers: observers.NewRetention(-1, 0)}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversInactive != 0 {
		t.Errorf("hid %d, want 0 (keep forever)", res.ObserversInactive)
	}
	if n := dbtest.CountWhere(t, db, "observers", "pubkey = $1 AND NOT inactive", "obs-ancient"); n != 1 {
		t.Error("obs-ancient should stay active")
	}

	// Positive control: the same observer is hidden under a finite window, so the
	// zero above came from the rule and not from a fixture that was never stale.
	res, err = Policy{Observers: observers.NewRetention(14, 0)}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversInactive != 1 {
		t.Fatalf("control: hid %d, want 1: the fixture is not stale enough to prove anything", res.ObserversInactive)
	}
}

func TestPurgeDeletesAnUnreferencedInactiveObserver(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	inactiveObserver(t, db, "obs-gone", now, 90)

	res, err := Policy{Observers: observers.Retention{PurgeDays: 30}}.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversPurged != 1 || observerExists(t, db, "obs-gone") {
		t.Errorf("purged %d, exists %v; want it hard-deleted", res.ObserversPurged, observerExists(t, db, "obs-gone"))
	}
}

// An observer whose id is still referenced by observations must survive the
// purge. The observations.observer_idx foreign key would reject the delete
// anyway; the NOT EXISTS guards make the purge skip the row instead of failing
// the whole statement.
func TestPurgeKeepsAnObserverThatObservationsStillReference(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	idx := inactiveObserver(t, db, "obs-referenced", now, 90)

	txID, _, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash: "h1", RawHex: "AA", RouteType: types.RouteFlood, PayloadType: types.PayloadADVERT, DecodedJSON: "{}",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
		TransmissionID: txID, ObserverIdx: &idx, Timestamp: now,
	}, nil, nil); err != nil || !inserted {
		t.Fatalf("observation: inserted=%v err=%v", inserted, err)
	}

	res, err := Policy{Observers: observers.Retention{PurgeDays: 30}}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversPurged != 0 || !observerExists(t, db, "obs-referenced") {
		t.Errorf("purged %d, exists %v; want it kept (referenced by observations)", res.ObserversPurged, observerExists(t, db, "obs-referenced"))
	}
	if orphans := dbtest.CountWhere(t, db, "observations", "observer_idx IS NOT NULL AND observer_idx NOT IN (SELECT id FROM observers)"); orphans != 0 {
		t.Errorf("orphaned observations = %d, want 0", orphans)
	}
}

func TestPurgeKeepsAnObserverThatMetricsStillReference(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	inactiveObserver(t, db, "obs-metrics", now, 90)
	noise := -100.0
	if err := db.CreateOrUpdateObserverMetrics(ctx, observers.MetricsInput{ObserverID: "obs-metrics", Timestamp: now, NoiseFloor: &noise}); err != nil {
		t.Fatal(err)
	}

	res, err := Policy{Observers: observers.Retention{PurgeDays: 30}}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversPurged != 0 || !observerExists(t, db, "obs-metrics") {
		t.Errorf("purged %d, exists %v; want it kept (referenced by observer_metrics)", res.ObserversPurged, observerExists(t, db, "obs-metrics"))
	}
}

func TestPurgeKeepsAnObserverThatDroppedPacketsStillReference(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	inactiveObserver(t, db, "obs-dropped", now, 90)
	inactiveObserver(t, db, "obs-unreferenced", now, 90) // purged: proves the referenced one did not block it
	if err := db.InsertDroppedPacket(ctx, database.DroppedPacket{Reason: "bad-sig", ObserverID: "obs-dropped"}); err != nil {
		t.Fatal(err)
	}

	res, err := Policy{Observers: observers.Retention{PurgeDays: 30}}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversPurged != 1 {
		t.Errorf("purged %d, want 1 (only obs-unreferenced)", res.ObserversPurged)
	}
	if !observerExists(t, db, "obs-dropped") {
		t.Error("obs-dropped was deleted, want kept (referenced by dropped_packets)")
	}
	if observerExists(t, db, "obs-unreferenced") {
		t.Error("obs-unreferenced was kept, want purged")
	}
}

// The purge runs after the packet prune, so an observer whose only reference was
// a packet this run deletes can go in the same run.
func TestPurgeFollowsThePacketPruneInTheSameRun(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	seedTransmissions(t, db, now, 3, 1, 10) // observer 0b00, last heard 10 days ago
	if err := db.MarkObserverInactive(ctx, fmtObserver(0)); err != nil {
		t.Fatal(err)
	}
	if err := db.RaiseRollupWatermark(ctx, now.AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	res, err := Policy{PacketDays: 5, Observers: observers.Retention{PurgeDays: 5}}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != 3 || res.ObserversPurged != 1 {
		t.Errorf("result = %+v, want 3 transmissions pruned and the observer purged in the same run", res)
	}
}

// An observer old enough to purge but not yet hidden is left to the stale step:
// the purge only ever finalises an inactive row.
func TestPurgeKeepsAnActiveObserver(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	at := now.AddDate(0, 0, -90)
	dbtest.Observer(t, db, "obs-active", "Active", "LAX", at, at)

	res, err := Policy{Observers: observers.Retention{PurgeDays: 30}}.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversPurged != 0 || !observerExists(t, db, "obs-active") {
		t.Errorf("purged %d, exists %v; want it kept (not inactive)", res.ObserversPurged, observerExists(t, db, "obs-active"))
	}
}

func TestPurgeKeepsAnObserverInsideTheWindow(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	inactiveObserver(t, db, "obs-recent", now, 20)

	res, err := Policy{Observers: observers.Retention{PurgeDays: 30}}.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversPurged != 0 || !observerExists(t, db, "obs-recent") {
		t.Errorf("purged %d, exists %v; want it kept (last seen inside the 30-day window)", res.ObserversPurged, observerExists(t, db, "obs-recent"))
	}
}

func TestPurgeIsOffWithoutAWindow(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	inactiveObserver(t, db, "obs-kept", now, 90)

	for _, days := range []int{0, -1} {
		res, err := Policy{Observers: observers.Retention{PurgeDays: days}}.Prune(dbtest.TestCtx(t), db, now)
		if err != nil {
			t.Fatal(err)
		}
		if res.ObserversPurged != 0 {
			t.Errorf("PurgeDays %d purged %d, want 0 (off)", days, res.ObserversPurged)
		}
	}
	if !observerExists(t, db, "obs-kept") {
		t.Error("obs-kept was deleted, want kept while the purge is off")
	}
}

package retention

import (
	"context"
	"errors"
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestPolicyFrom(t *testing.T) {
	for _, c := range []struct {
		name string
		in   *config.Retention
		want Policy
	}{
		{"no section: everything off but the metrics and observer defaults", nil,
			Policy{MetricsDays: DefaultMetricsDays, Observers: observers.Retention{StaleDays: observers.DefaultStaleDays}}},
		{"empty section", &config.Retention{},
			Policy{MetricsDays: DefaultMetricsDays, Observers: observers.Retention{StaleDays: observers.DefaultStaleDays}}},
		{"negative windows are off, negative metrics fall back to the default",
			&config.Retention{PacketDays: -1, MetricsDays: -5, ClientRxDays: -1, ClientRxObsDays: -1, ClientRfDays: -1, ClientRegionsDays: -1},
			Policy{MetricsDays: DefaultMetricsDays, Observers: observers.Retention{StaleDays: observers.DefaultStaleDays}}},
		{"every window set",
			&config.Retention{ObserverDays: 30, ObserverPurgeDays: 90, PacketDays: 90, MetricsDays: 10, ClientRxDays: 60, ClientRxObsDays: 7, ClientRfDays: 14, ClientRegionsDays: 21},
			Policy{Observers: observers.Retention{StaleDays: 30, PurgeDays: 90},
				PacketDays: 90, MetricsDays: 10, ClientRxDays: 60, ClientRxObsDays: 7, ClientRfDays: 14, ClientRegionsDays: 21}},
		{"observerDays -1 keeps silent observers forever",
			&config.Retention{ObserverDays: -1, ObserverPurgeDays: 60, PacketDays: 5},
			Policy{PacketDays: 5, MetricsDays: DefaultMetricsDays, Observers: observers.Retention{PurgeDays: 60}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := PolicyFrom(c.in); got != c.want {
				t.Errorf("PolicyFrom = %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestWarningsFlagAPacketWindowThatTheWatermarkAlwaysBinds(t *testing.T) {
	if got := (Policy{PacketDays: 0}).Warnings(); len(got) != 0 {
		t.Errorf("disabled packets warned: %v", got)
	}
	if got := (Policy{PacketDays: database.RollupWindowDays}).Warnings(); len(got) != 1 {
		t.Errorf("packetDays equal to the rollup window: warnings = %v, want 1", got)
	}
	if got := (Policy{PacketDays: database.RollupWindowDays + 1}).Warnings(); len(got) != 0 {
		t.Errorf("packetDays past the rollup window warned: %v", got)
	}
}

// TestPruneInBatches pins the loop's contract. Batching still matters on
// Postgres: it bounds transaction size and WAL volume, and how long vacuum
// waits to reclaim the rows. The number of calls is the deterministic proxy:
// N calls means no single statement ever deleted more than one batch.
func TestPruneInBatches(t *testing.T) {
	const batch = 100

	// fake simulates a table holding `rows` aged rows: each call removes up to limit.
	fake := func(rows int64, calls *int) pruneBatchFn {
		return func(_ context.Context, _ time.Time, limit int32) (int64, error) {
			*calls++
			n := min(rows, int64(limit))
			rows -= n
			return n, nil
		}
	}

	for _, c := range []struct {
		name        string
		rows        int64
		wantBatches int
	}{
		{"nothing aged: one empty batch", 0, 1},
		{"less than a batch: one short batch ends the loop", 37, 1},
		{"exactly one batch: a second, empty batch proves nothing is left", batch, 2},
		{"two full batches plus a partial: no terminating empty batch", 2*batch + 37, 3},
		{"exact multiple: the last batch is full, so one more runs empty", 2 * batch, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			total, batches, err := pruneInBatches(t.Context(), time.Now(), batch, fake(c.rows, &calls))
			if err != nil {
				t.Fatal(err)
			}
			if total != c.rows {
				t.Errorf("total = %d, want %d", total, c.rows)
			}
			if batches != c.wantBatches || calls != c.wantBatches {
				t.Errorf("batches = %d (calls %d), want %d", batches, calls, c.wantBatches)
			}
		})
	}

	t.Run("an error returns what the earlier batches already deleted", func(t *testing.T) {
		calls := 0
		total, batches, err := pruneInBatches(t.Context(), time.Now(), batch,
			func(context.Context, time.Time, int32) (int64, error) {
				calls++
				if calls == 2 {
					return 0, errors.New("boom")
				}
				return batch, nil
			})
		// Those rows are gone, so reporting 0 would be wrong.
		if err == nil || total != batch || batches != 1 {
			t.Fatalf("total/batches/err = %d/%d/%v, want %d/1/boom", total, batches, err, batch)
		}
	})
}

// fmtObserver is the pubkey of the j-th observer seedTransmissions creates.
func fmtObserver(j int) string { return fmt.Sprintf("%064x", 0x0b00+j) }

// seedTransmissions seeds n transmissions stamped ageDays before now, each with
// obsPerTx observations that each carry one hop row. It goes through
// CreateOrUpdateObserver, CreateOrUpdateTransmission and InsertObservationWithHops
// so the schema's CHECKs and foreign keys validate the fixture. Each observation
// slot gets its own observer, which keeps the (transmission, observer, path)
// dedup key distinct.
func seedTransmissions(t *testing.T, db *database.DB, now time.Time, n, obsPerTx, ageDays int) {
	t.Helper()
	ctx := t.Context()
	at := now.AddDate(0, 0, -ageDays)

	observerIdx := make([]int64, obsPerTx)
	for j := range obsPerTx {
		name := fmt.Sprintf("prune-obs-%d", j)
		idx, err := db.CreateOrUpdateObserver(ctx, observers.Input{
			ID:        fmtObserver(j),
			Name:      &name,
			IATA:      "BRU",
			LastSeen:  at,
			IngestNow: at,
		})
		if err != nil {
			t.Fatalf("seed observer %d: %v", j, err)
		}
		observerIdx[j] = idx
	}

	for i := 1; i <= n; i++ {
		txID, _, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash:        fmt.Sprintf("%08x%08x", ageDays, i),
			RawHex:      "AA",
			RouteType:   types.RouteTransportFlood,
			PayloadType: types.PayloadType(1),
			DecodedJSON: "{}",
		}, at)
		if err != nil {
			t.Fatalf("seed transmission %d: %v", i, err)
		}
		for j := range obsPerTx {
			snr, rssi := 1.0, -100.0
			_, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
				TransmissionID: txID,
				ObserverIdx:    &observerIdx[j],
				SNR:            &snr,
				RSSI:           &rssi,
				Timestamp:      at,
			}, []string{"aa"}, []*string{nil})
			if err != nil {
				t.Fatalf("seed observation %d/%d: %v", i, j, err)
			}
			if !inserted {
				t.Fatalf("expected observation to be inserted for %d/%d", i, j)
			}
		}
	}
}

func TestPrunePacketsSkipsWhileRollupStateHasNoRow(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	seedTransmissions(t, db, now, 5, 1, 10)

	res, err := Policy{PacketDays: 5}.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != 0 || res.PacketsPruned || res.PacketCutoff.Allowed() {
		t.Fatalf("result = %+v, want nothing pruned: nothing is final until the rollup job has run", res)
	}
	if got := dbtest.CountRows(t, db, "transmissions"); got != 5 {
		t.Fatalf("transmissions = %d, want 5 untouched", got)
	}
}

// The rows are ten days old and retention is five, so retention allows the
// delete. The watermark decides: the rollups are final only through twelve
// days ago, then through nine.
func TestPrunePacketsNeverPassesTheRollupWatermark(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	seedTransmissions(t, db, now, 5, 1, 10)
	today := now.Truncate(24 * time.Hour)
	policy := Policy{PacketDays: 5}

	if err := db.RaiseRollupWatermark(ctx, today.AddDate(0, 0, -12)); err != nil {
		t.Fatal(err)
	}
	res, err := policy.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != 0 || !res.PacketsPruned || !res.PacketCutoff.Binding() {
		t.Fatalf("with the watermark 12 days back: %+v, want 0 deleted and the watermark binding", res)
	}

	if err := db.RaiseRollupWatermark(ctx, today.AddDate(0, 0, -9)); err != nil {
		t.Fatal(err)
	}
	res, err = policy.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != 5 {
		t.Fatalf("pruned %d with the watermark 9 days back, want 5", res.Packets)
	}
}

// TestPrunePacketsSpansBatchesAndKeepsFreshRows covers the correctness risk the
// batching introduces: with a LIMIT on the batch, a cutoff that straddles several
// batches must still delete every aged row and no fresh one.
func TestPrunePacketsSpansBatchesAndKeepsFreshRows(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	const batch = 50
	const aged = batch + 11
	const fresh = 17
	const obsPerTx = 3
	seedTransmissions(t, db, now, aged, obsPerTx, 10)
	seedTransmissions(t, db, now, fresh, obsPerTx, 0)
	// The rollups are final through yesterday, past the 5-day cutoff, so
	// retention alone decides.
	if err := db.RaiseRollupWatermark(ctx, now.AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	res, err := Policy{PacketDays: 5}.prune(ctx, db, now, batch)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != aged || res.PacketCutoff.Binding() {
		t.Fatalf("pruned %d (binding %v), want %d with retention deciding", res.Packets, res.PacketCutoff.Binding(), aged)
	}
	if got := dbtest.CountRows(t, db, "transmissions"); got != fresh {
		t.Errorf("transmissions = %d, want %d fresh kept", got, fresh)
	}
	if got := dbtest.CountRows(t, db, "observations"); got != fresh*obsPerTx {
		t.Errorf("observations = %d, want %d", got, fresh*obsPerTx)
	}
	var hops int
	dbtest.MustScan(t, dbtest.QueryRow(t, db, `SELECT COALESCE(SUM(cardinality(hop_prefixes)), 0)::int FROM observations`), &hops)
	if hops != fresh*obsPerTx {
		t.Errorf("hops on surviving observations = %d, want %d", hops, fresh*obsPerTx)
	}
}

// TestPruneBatchesRunAgainstRealSQL runs the loop with the real batch statement
// and a small batch, so a fixture of a few hundred rows crosses several batches.
func TestPruneBatchesRunAgainstRealSQL(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	const batch = 50
	const aged = batch*2 + 37
	seedTransmissions(t, db, now, aged, 2, 10)

	calls := 0
	total, batches, err := pruneInBatches(ctx, now.AddDate(0, 0, -5), batch,
		func(ctx context.Context, cutoff time.Time, limit int32) (int64, error) {
			calls++
			return db.PruneTransmissionsBatch(ctx, cutoff, limit)
		})
	if err != nil {
		t.Fatal(err)
	}
	if total != aged || batches != 3 || calls != 3 {
		t.Fatalf("total/batches = %d/%d, want %d/3 (the delete must be chunked)", total, batches, aged)
	}
	for _, tbl := range []string{"transmissions", "observations", "observation_frames"} {
		if n := dbtest.CountRows(t, db, tbl); n != 0 {
			t.Errorf("%s has %d rows left, want 0", tbl, n)
		}
	}
}

// A zero or negative window is off. The rows are ten days old: without the
// short-circuit, 0 days means a cutoff of now and -1 a cutoff in the future, so
// either would delete them.
func TestPrunePacketsDisabledDeletesNothing(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	seedTransmissions(t, db, now, 5, 1, 10)
	if err := db.RaiseRollupWatermark(ctx, now.AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	for _, days := range []int{0, -1} {
		res, err := Policy{PacketDays: days}.Prune(ctx, db, now)
		if err != nil {
			t.Fatalf("PacketDays %d: %v", days, err)
		}
		if res.Packets != 0 || res.PacketsPruned {
			t.Fatalf("PacketDays %d: %+v, want nothing pruned", days, res)
		}
	}
	if got := dbtest.CountRows(t, db, "transmissions"); got != 5 {
		t.Fatalf("transmissions = %d, want 5 untouched", got)
	}
}

// Nothing has aged out yet: one empty batch, then the loop exits.
func TestPrunePacketsNothingAgedKeepsEverything(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	seedTransmissions(t, db, now, 9, 2, 0)
	if err := db.RaiseRollupWatermark(ctx, now.AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	res, err := Policy{PacketDays: 5}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != 0 || !res.PacketsPruned {
		t.Fatalf("result = %+v, want the prune to run and delete nothing", res)
	}
	if got := dbtest.CountRows(t, db, "transmissions"); got != 9 {
		t.Fatalf("transmissions = %d, want 9 kept", got)
	}
}

// The lifetime total of a rollup is the sum of its hours before the watermark
// plus a live count from the watermark on. It must not change when the prune
// removes the raw rows.
func TestLifetimeTotalsSurviveARollupAndAPrune(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	const oldTx, freshTx, obsPerTx = 5, 3, 2
	seedTransmissions(t, db, now, oldTx, obsPerTx, 10)
	seedTransmissions(t, db, now, freshTx, obsPerTx, 0)

	if _, err := db.RunHourlyRollup(ctx, now, database.RollupOptions{ActiveWindow: 7 * 24 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	wm, found, err := db.RollupWatermark(ctx)
	if err != nil || !found {
		t.Fatalf("watermark found=%v err=%v", found, err)
	}

	lifetime := func() (transmissions, observations int) {
		t.Helper()
		dbtest.MustScan(t, dbtest.QueryRow(t, db, `SELECT
			(SELECT COALESCE(sum(transmissions), 0) FROM packet_stats_hourly WHERE hour < $1)::int
			  + (SELECT count(*) FROM transmissions WHERE first_seen >= $1)::int,
			(SELECT COALESCE(sum(observations), 0) FROM packet_stats_hourly WHERE hour < $1)::int
			  + (SELECT count(*) FROM observations o JOIN transmissions t ON t.id = o.transmission_id WHERE t.first_seen >= $1)::int`, wm),
			&transmissions, &observations)
		return transmissions, observations
	}
	txBefore, obsBefore := lifetime()
	if txBefore != oldTx+freshTx || obsBefore != (oldTx+freshTx)*obsPerTx {
		t.Fatalf("lifetime before the prune = %d transmissions, %d observations; want %d and %d",
			txBefore, obsBefore, oldTx+freshTx, (oldTx+freshTx)*obsPerTx)
	}

	res, err := Policy{PacketDays: 5}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.Packets != oldTx {
		t.Fatalf("pruned %d, want the %d old transmissions", res.Packets, oldTx)
	}
	if got := dbtest.CountRows(t, db, "transmissions"); got != freshTx {
		t.Fatalf("transmissions left = %d, want %d", got, freshTx)
	}
	if txAfter, obsAfter := lifetime(); txAfter != txBefore || obsAfter != obsBefore {
		t.Errorf("lifetime after the prune = %d, %d; before it was %d, %d", txAfter, obsAfter, txBefore, obsBefore)
	}
}

// seedEveryWindow puts one row 40 days old and one a day old into every table the
// policy prunes, and returns the policy that keeps 7 days of each.
func seedEveryWindow(t *testing.T, db *database.DB, now time.Time) Policy {
	t.Helper()
	ctx := t.Context()
	old, recent := now.AddDate(0, 0, -40), now.AddDate(0, 0, -1)

	seedTransmissions(t, db, now, 1, 1, 40)
	seedTransmissions(t, db, now, 1, 1, 1)
	if err := db.RaiseRollupWatermark(ctx, now.AddDate(0, 0, -1).Truncate(time.Hour)); err != nil {
		t.Fatal(err)
	}

	observer := fmtObserver(0)
	for _, at := range []time.Time{old, recent} {
		noise := -110.0
		if err := db.CreateOrUpdateObserverMetrics(ctx, observers.MetricsInput{ObserverID: observer, Timestamp: at, NoiseFloor: &noise}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.InsertClientReception(ctx, types.ClientReception{
			RxPubkey: "rxa", HeardKey: "a1b2", HeardKeyLen: 2, Lat: 39.1, Lon: -84.5,
			RxAt: at, IngestedAt: at, Src: "ble",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.InsertClientRxObservation(ctx, &types.ClientRxObservation{
			RxPubkey: "rxa", RxAt: at, IngestedAt: at, PktHash: "0123456789abcdef",
			RouteType: types.RouteFlood, PayloadType: types.PayloadADVERT, HashSize: 1, HopCount: 0, Lat: 39.1, Lon: -84.5,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.InsertClientRfSample(ctx, &types.ClientRfSample{
			RxPubkey: "rxa", SampledAt: at, IngestedAt: at, Lat: 39.1, Lon: -84.5, UptimeSecs: 1000,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.InsertClientDeclaredRegions(ctx, &types.ClientDeclaredRegions{
			Target: "t1", RxPubkey: "rxa", ObservedAt: at, IngestedAt: at, Regions: []string{"be"},
		}); err != nil {
			t.Fatal(err)
		}
		dbtest.Exec(t, db, `INSERT INTO dropped_packets (hash, reason, dropped_at) VALUES ($1, 'test', $2)`, fmt.Sprintf("d%d", at.Unix()), at)
	}
	return Policy{PacketDays: 7, MetricsDays: 7, ClientRxDays: 7, ClientRxObsDays: 7, ClientRfDays: 7, ClientRegionsDays: 7}
}

// One run prunes every window. The ingestor's ticker used to skip the windows
// after the first one that deleted anything, so this seeds an old row in all of
// them and checks that each is gone.
func TestPruneRunsEveryWindowInOneRun(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	policy := seedEveryWindow(t, db, now)

	res, err := policy.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	want := Result{
		Packets: 1, PacketCutoff: res.PacketCutoff, PacketsPruned: true,
		Metrics: 1, DroppedPackets: 1, ClientReceptions: 1, ClientRxObservations: 1, ClientRfSamples: 1, DeclaredRegions: 1,
	}
	if res != want {
		t.Errorf("result = %+v, want %+v", res, want)
	}
	if res.Total() != 7 {
		t.Errorf("Total = %d, want 7", res.Total())
	}
	for _, table := range []string{"transmissions", "observer_metrics", "dropped_packets", "client_receptions", "client_rx_observations", "client_rf_samples", "node_declared_regions"} {
		if got := dbtest.CountRows(t, db, table); got != 1 {
			t.Errorf("%s has %d rows, want only the recent one", table, got)
		}
	}
}

func TestPruneLeavesAWindowThatIsOff(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	policy := seedEveryWindow(t, db, now)
	policy.ClientRxObsDays = 0
	policy.ClientRfDays = 0

	res, err := policy.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ClientRxObservations != 0 || res.ClientRfSamples != 0 {
		t.Errorf("result = %+v, want the two disabled windows untouched", res)
	}
	for _, table := range []string{"client_rx_observations", "client_rf_samples"} {
		if got := dbtest.CountRows(t, db, table); got != 2 {
			t.Errorf("%s has %d rows, want both kept", table, got)
		}
	}
	if got := dbtest.CountRows(t, db, "client_receptions"); got != 1 {
		t.Errorf("client_receptions has %d rows, want the enabled window pruned", got)
	}
}

func TestPruneWithAnEmptyPolicyDeletesNothing(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	seedEveryWindow(t, db, now)

	res, err := Policy{}.Prune(dbtest.TestCtx(t), db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res != (Result{}) {
		t.Errorf("result = %+v, want the zero result", res)
	}
	if got := dbtest.CountRows(t, db, "dropped_packets"); got != 2 {
		t.Errorf("dropped_packets has %d rows, want both kept", got)
	}
}

func TestPruneReportsACanceledContext(t *testing.T) {
	db := dbtest.New(t)
	now := time.Now().UTC()
	policy := seedEveryWindow(t, db, now)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	res, err := policy.Prune(ctx, db, now)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if res.Total() != 0 {
		t.Errorf("result = %+v, want nothing deleted after the cancel", res)
	}
}

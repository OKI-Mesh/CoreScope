package database_test

import (
	"errors"
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// rollupNow is the clock of every test here: 15:20 on 10 March 2026, UTC.
var rollupNow = time.Date(2026, 3, 10, 15, 20, 0, 0, time.UTC)

// rollupOptions are the settings of every run here: the server's 7-day active
// window and no foreign buffer.
var rollupOptions = database.RollupOptions{ActiveWindow: 7 * 24 * time.Hour, ForeignBufferMeters: 0}

type rollupTables struct {
	packet   []string
	observer []string
	channel  []string
}

func readRollupTables(t *testing.T, db *database.DB) rollupTables {
	t.Helper()
	const hour = `to_char(hour AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI')`
	return rollupTables{
		packet: rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s|%s|%s', `+hour+`, payload_type, route_type,
			COALESCE(scope_name, '-'), transmissions, observations)
			FROM packet_stats_hourly ORDER BY hour, payload_type, route_type, scope_name`),
		observer: rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', `+hour+`, observer_idx, observations,
			snr_count, COALESCE(snr_sum::text, '-'), COALESCE(snr_min::text, '-'), COALESCE(snr_max::text, '-'),
			rssi_count, COALESCE(rssi_sum::text, '-'), COALESCE(rssi_min::text, '-'), COALESCE(rssi_max::text, '-'))
			FROM observer_stats_hourly ORDER BY hour, observer_idx`),
		channel: rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s', `+hour+`, channel_hash, channel_encrypted::text, messages)
			FROM channel_stats_hourly ORDER BY hour, channel_hash, channel_encrypted`),
	}
}

func rollupQueryStrings(t *testing.T, db *database.DB, query string) []string {
	t.Helper()
	rows, err := db.Conn().Pool().Query(t.Context(), query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

func (got rollupTables) mustEqual(t *testing.T, want rollupTables) {
	t.Helper()
	for _, c := range []struct {
		name      string
		got, want []string
	}{
		{"packet_stats_hourly", got.packet, want.packet},
		{"observer_stats_hourly", got.observer, want.observer},
		{"channel_stats_hourly", got.channel, want.channel},
	} {
		if !slices.Equal(c.got, c.want) {
			t.Errorf("%s:\n got  %q\n want %q", c.name, c.got, c.want)
		}
	}
}

type rollupFixture struct {
	o1, o2 int64 // observer ids
	tx     map[string]int64
}

// seedRollupFixture writes six transmissions through the real writers. Their
// hours, with the day each belongs to:
//
//	t1, t2  2 March 09:00        two unscoped type-4 transmissions in one hour
//	t3      5 March 23:00        heard again at 00:03 on the 6th: counts in the hour of first_seen
//	t4      6 March 00:00        scoped, on the first instant of its day
//	t5, t6  10 March 14:00       today, so provisional
//
// Observer o2's observation of t1 carries no SNR and no RSSI.
func seedRollupFixture(t *testing.T, db *database.DB) rollupFixture {
	t.Helper()
	ctx := t.Context()
	at := func(day, hour, minute, second int) time.Time {
		return time.Date(2026, 3, day, hour, minute, second, 0, time.UTC)
	}

	var f rollupFixture
	f.tx = map[string]int64{}
	for i, name := range []string{"rollup-o1", "rollup-o2"} {
		id, err := db.CreateOrUpdateObserver(ctx, observers.Input{
			ID:        fmt.Sprintf("%064x", 0x0c00+i),
			Name:      &name,
			IATA:      "BRU",
			LastSeen:  at(1, 0, 0, 0),
			IngestNow: at(1, 0, 0, 0),
		})
		if err != nil {
			t.Fatalf("observer %s: %v", name, err)
		}
		if i == 0 {
			f.o1 = id
		} else {
			f.o2 = id
		}
	}

	scope := "#oh"
	for _, tx := range []struct {
		name  string
		input transmissions.Input
		first time.Time
	}{
		{"t1", transmissions.Input{Hash: "aa01", RawHex: "AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: "{}"}, at(2, 9, 5, 0)},
		{"t2", transmissions.Input{Hash: "aa02", RawHex: "AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: "{}"}, at(2, 9, 50, 0)},
		{"t3", transmissions.Input{Hash: "aa03", RawHex: "AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(5), DecodedJSON: "{}", ChannelHash: "3A", ChannelEncrypted: true}, at(5, 23, 59, 0)},
		{"t4", transmissions.Input{Hash: "aa04", RawHex: "AA", RouteType: types.RouteType(0), PayloadType: types.PayloadType(4), DecodedJSON: "{}", ScopeName: &scope}, at(6, 0, 0, 0)},
		{"t5", transmissions.Input{Hash: "aa05", RawHex: "AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(5), DecodedJSON: "{}", ChannelHash: "3A", ChannelEncrypted: true}, at(10, 14, 30, 0)},
		{"t6", transmissions.Input{Hash: "aa06", RawHex: "AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(5), DecodedJSON: "{}", ChannelHash: "5B", ChannelEncrypted: false}, at(10, 14, 40, 0)},
	} {
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, tx.input, tx.first)
		if err != nil || !isNew {
			t.Fatalf("transmission %s: isNew=%v err=%v", tx.name, isNew, err)
		}
		f.tx[tx.name] = id
	}

	f2 := func(v float64) *float64 { return &v }
	for _, o := range []struct {
		tx       string
		observer int64
		at       time.Time
		snr      *float64
		rssi     *float64
	}{
		{"t1", f.o1, at(2, 9, 5, 10), f2(5.5), f2(-90)},
		{"t1", f.o2, at(2, 9, 5, 20), nil, nil},
		{"t2", f.o1, at(2, 9, 50, 10), f2(1.5), f2(-100)},
		{"t3", f.o1, at(6, 0, 3, 0), f2(3), f2(-95)},
		{"t4", f.o2, at(6, 0, 0, 30), f2(2), f2(-80)},
		{"t5", f.o1, at(10, 14, 30, 10), f2(4), f2(-85)},
		{"t5", f.o2, at(10, 14, 30, 20), f2(6), f2(-75)},
		{"t6", f.o1, at(10, 14, 40, 5), nil, nil},
	} {
		f.addObservation(t, db, o.tx, o.observer, o.at, o.snr, o.rssi, "")
	}
	return f
}

// addObservation inserts one observation. pathHash keeps a second observation
// by the same observer of the same transmission from being a duplicate.
func (f rollupFixture) addObservation(t *testing.T, db *database.DB, tx string, observer int64, at time.Time, snr, rssi *float64, pathHash string) {
	t.Helper()
	_, inserted, err := db.InsertObservationWithHops(t.Context(), transmissions.ObservationInput{
		TransmissionID: f.tx[tx],
		ObserverIdx:    &observer,
		SNR:            snr,
		RSSI:           rssi,
		PathHash:       pathHash,
		Timestamp:      at,
	}, nil, nil)
	if err != nil || !inserted {
		t.Fatalf("observation of %s: inserted=%v err=%v", tx, inserted, err)
	}
}

// want is what the tables hold after a run at rollupNow over the fixture.
func (f rollupFixture) want() rollupTables {
	o1, o2 := f.o1, f.o2
	return rollupTables{
		packet: []string{
			"2026-03-02 09:00|4|1|-|2|3",
			"2026-03-05 23:00|5|1|-|1|1",
			"2026-03-06 00:00|4|0|#oh|1|1",
			"2026-03-10 14:00|5|1|-|2|3",
		},
		observer: []string{
			fmt.Sprintf("2026-03-02 09:00|%d|2|2|7|1.5|5.5|2|-190|-100|-90", o1),
			fmt.Sprintf("2026-03-02 09:00|%d|1|0|-|-|-|0|-|-|-", o2),
			fmt.Sprintf("2026-03-05 23:00|%d|1|1|3|3|3|1|-95|-95|-95", o1),
			fmt.Sprintf("2026-03-06 00:00|%d|1|1|2|2|2|1|-80|-80|-80", o2),
			fmt.Sprintf("2026-03-10 14:00|%d|2|1|4|4|4|1|-85|-85|-85", o1),
			fmt.Sprintf("2026-03-10 14:00|%d|1|1|6|6|6|1|-75|-75|-75", o2),
		},
		channel: []string{
			"2026-03-05 23:00|3A|true|1",
			"2026-03-10 14:00|3A|true|1",
			"2026-03-10 14:00|5B|false|1",
		},
	}
}

func TestRunHourlyRollupBuildsTheHourlyTables(t *testing.T) {
	db := dbtest.New(t)
	f := seedRollupFixture(t, db)

	run, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions)
	if err != nil {
		t.Fatal(err)
	}
	if run.Skipped || !run.CreatedState {
		t.Errorf("run = %+v, want a run that created the rollup_state row", run)
	}
	if want := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC); !run.From.Equal(want) {
		t.Errorf("From = %s, want %s (the day of the oldest transmission)", run.From, want)
	}
	if want := time.Date(2026, 3, 10, 16, 0, 0, 0, time.UTC); !run.To.Equal(want) {
		t.Errorf("To = %s, want %s (the end of the current hour)", run.To, want)
	}
	if run.Days != 9 {
		t.Errorf("Days = %d, want 9 (2 to 10 March)", run.Days)
	}
	wantThrough := time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC)
	if !run.RolledThrough.Equal(wantThrough) {
		t.Errorf("RolledThrough = %s, want %s (seven days before 10 March)", run.RolledThrough, wantThrough)
	}
	through, found, err := db.RollupWatermark(t.Context())
	if err != nil || !found || !through.Equal(wantThrough) {
		t.Errorf("watermark = %s found=%v err=%v, want %s", through, found, err, wantThrough)
	}

	readRollupTables(t, db).mustEqual(t, f.want())
}

func TestRunHourlyRollupTwiceChangesNothing(t *testing.T) {
	db := dbtest.New(t)
	f := seedRollupFixture(t, db)

	for i := range 2 {
		run, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions)
		if err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
		if run.CreatedState != (i == 0) {
			t.Errorf("run %d: CreatedState = %v", i+1, run.CreatedState)
		}
		readRollupTables(t, db).mustEqual(t, f.want())
	}
}

// A late observation is counted while its hour is provisional and ignored once
// the watermark has passed it: the hour is final, and its raw rows may be gone.
func TestRunHourlyRollupCountsLateObservationsOnlyInProvisionalHours(t *testing.T) {
	db := dbtest.New(t)
	f := seedRollupFixture(t, db)
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}

	snr, rssi := 9.0, -70.0
	late := time.Date(2026, 3, 10, 15, 0, 0, 0, time.UTC)
	f.addObservation(t, db, "t1", f.o2, late, &snr, &rssi, "late") // final hour, 2 March
	f.addObservation(t, db, "t4", f.o1, late, &snr, &rssi, "late") // provisional hour, 6 March
	f.addObservation(t, db, "t5", f.o1, late, &snr, &rssi, "late") // provisional hour, today

	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}

	want := f.want()
	want.packet[2] = "2026-03-06 00:00|4|0|#oh|1|2"
	want.packet[3] = "2026-03-10 14:00|5|1|-|2|4"
	want.observer = []string{
		want.observer[0], want.observer[1], want.observer[2],
		fmt.Sprintf("2026-03-06 00:00|%d|1|1|9|9|9|1|-70|-70|-70", f.o1),
		want.observer[3],
		fmt.Sprintf("2026-03-10 14:00|%d|3|2|13|4|9|2|-155|-85|-70", f.o1),
		want.observer[5],
	}
	readRollupTables(t, db).mustEqual(t, want)
}

func TestRunHourlyRollupAdvancesTheWatermarkAsDaysPass(t *testing.T) {
	db := dbtest.New(t)
	seedRollupFixture(t, db)
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}

	run, err := db.RunHourlyRollup(t.Context(), rollupNow.AddDate(0, 0, 3), rollupOptions)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 3, 6, 0, 0, 0, 0, time.UTC)
	if !run.RolledThrough.Equal(want) || run.CreatedState {
		t.Errorf("run = %+v, want the watermark advanced to %s", run, want)
	}
	// The run recomputes from the old watermark (3 March), so the three days of
	// 3 to 5 March now being final are rebuilt once more, not skipped.
	if !run.From.Equal(time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("From = %s, want 3 March", run.From)
	}
}

func TestRunHourlyRollupOnAnEmptyDatabaseCreatesTheWatermarkAtToday(t *testing.T) {
	db := dbtest.New(t)

	run, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions)
	if err != nil {
		t.Fatal(err)
	}
	today := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	if !run.CreatedState || run.Days != 1 || !run.From.Equal(today) || !run.RolledThrough.Equal(today) {
		t.Errorf("run = %+v, want one day recomputed from %s and the watermark there", run, today)
	}
	readRollupTables(t, db).mustEqual(t, rollupTables{packet: []string{}, observer: []string{}, channel: []string{}})
}

func TestRunHourlyRollupSkipsWhileAnotherRunnerHoldsTheLock(t *testing.T) {
	db := dbtest.New(t)
	seedRollupFixture(t, db)

	var run database.RollupRun
	err := pgdb.New(db.Conn().Pool()).InTx(t.Context(), func(q *pgdb.Queries) error {
		held, err := q.TryRollupXactLock(t.Context(), database.RollupLockKey)
		if err != nil || !held {
			return fmt.Errorf("taking the lock: held=%v err=%v", held, err)
		}
		run, err = db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions)
		return err
	})
	if err != nil || !run.Skipped {
		t.Fatalf("run while locked = %+v, %v; want a skipped run", run, err)
	}
	if _, found, _ := db.RollupWatermark(t.Context()); found {
		t.Error("a skipped run created the rollup_state row")
	}

	run, err = db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions)
	if err != nil || run.Skipped {
		t.Fatalf("run after release = %+v, %v; want a real run", run, err)
	}
}

func TestConcurrentRollupRunsLeaveTheTablesCorrect(t *testing.T) {
	db := dbtest.New(t)
	f := seedRollupFixture(t, db)

	const runners = 8
	runs := make([]database.RollupRun, runners)
	errs := make([]error, runners)
	var wg sync.WaitGroup
	for i := range runners {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runs[i], errs[i] = db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions)
		}()
	}
	wg.Wait()

	ran := 0
	for i := range runners {
		if errs[i] != nil {
			t.Errorf("runner %d: %v", i, errs[i])
		}
		if !runs[i].Skipped {
			ran++
		}
	}
	if ran == 0 {
		t.Error("every runner skipped; one of them must have taken the lock")
	}
	readRollupTables(t, db).mustEqual(t, f.want())
}

func TestRaiseRollupWatermarkNeverMovesBackAndNeedsAWholeHour(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	day := func(d int) time.Time { return time.Date(2026, 3, d, 0, 0, 0, 0, time.UTC) }

	if err := db.RaiseRollupWatermark(ctx, day(5)); err != nil {
		t.Fatal(err)
	}
	if err := db.RaiseRollupWatermark(ctx, day(4)); err != nil {
		t.Fatal(err)
	}
	if got, found, err := db.RollupWatermark(ctx); err != nil || !found || !got.Equal(day(5)) {
		t.Errorf("watermark = %s found=%v err=%v, want it kept at %s", got, found, err, day(5))
	}
	err := db.RaiseRollupWatermark(ctx, day(6).Add(30*time.Minute))
	if err == nil || !strings.Contains(err.Error(), "rollup_state_hour_utc") {
		t.Errorf("a half-hour watermark: err = %v, want a rollup_state_hour_utc violation", err)
	}
}

func TestPruneCutoffNeverPassesTheWatermark(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	day := func(d int) time.Time { return time.Date(2026, 3, d, 0, 0, 0, 0, time.UTC) }

	none, err := db.PruneCutoff(ctx, day(1))
	if err != nil {
		t.Fatal(err)
	}
	if none.Allowed() || !none.Before().IsZero() || none.Binding() {
		t.Errorf("without a watermark: %+v allowed=%v before=%s, want no prune", none, none.Allowed(), none.Before())
	}

	if err := db.RaiseRollupWatermark(ctx, day(5)); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name        string
		wanted      time.Time
		wantBefore  time.Time
		wantBinding bool
	}{
		{"retention is the earlier side", day(2), day(2), false},
		{"the watermark is the earlier side", day(9), day(5), true},
		{"both are the same instant", day(5), day(5), false},
	} {
		got, err := db.PruneCutoff(ctx, c.wanted)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Allowed() || !got.Before().Equal(c.wantBefore) || got.Binding() != c.wantBinding {
			t.Errorf("%s: before=%s binding=%v, want %s %v", c.name, got.Before(), got.Binding(), c.wantBefore, c.wantBinding)
		}
	}
}

// The prune follows last_seen: a transmission that is still being heard stays,
// however old its first_seen.
func TestPruneTransmissionsBatchKeepsATransmissionStillBeingHeard(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	old := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	cutoff := time.Date(2026, 3, 5, 0, 0, 0, 0, time.UTC)

	for _, hash := range []string{"bb01", "bb02"} {
		if _, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: hash, RawHex: "AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: "{}",
		}, old); err != nil || !isNew {
			t.Fatalf("transmission %s: isNew=%v err=%v", hash, isNew, err)
		}
	}
	stillHeard, err := db.GetPacketByHash(ctx, "bb02")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BumpTransmissionLastSeen(ctx, stillHeard.ID, time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}

	deleted, err := db.PruneTransmissionsBatch(ctx, cutoff, 10)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Errorf("deleted %d, want 1", deleted)
	}
	if _, err := db.GetPacketByHash(ctx, "bb01"); !errors.Is(err, database.ErrNotFound) {
		t.Errorf("the transmission last heard before the cutoff must be gone, got %v", err)
	}
	if _, err := db.GetPacketByHash(ctx, "bb02"); err != nil {
		t.Errorf("the transmission heard after the cutoff must stay: %v", err)
	}
}

// TestPruneBatchSelectCanUseTheLastSeenIndex pins the plan of the batch select.
// The steady-state, nothing-left batch is cheap only if it walks idx_tx_activity
// (last_seen) instead of scanning the table. The ORDER BY includes id as a
// tiebreaker, so Postgres may add an incremental sort over the index for rows
// sharing a last_seen. That is expected and cheap with a LIMIT. (On a 400,000
// row table with statistics, the first 250 rows came back in well under a
// millisecond that way.) The first_seen condition is a filter on the same scan:
// it keeps a row out of the prune unless its rollup hour is final, and costs
// no second index.
//
// The SQL is a copy of the batch CTE's select in the .sql file, so keep the two
// in step. This proves the index CAN serve the query, not that the planner
// chooses it on production data (the post-cutover EXPLAIN ANALYZE covers that).
func TestPruneBatchSelectCanUseTheLastSeenIndex(t *testing.T) {
	db := dbtest.New(t)
	plan := dbtest.ExplainPlan(t, db, `SELECT id FROM transmissions
		WHERE last_seen < '2026-01-01T00:00:00Z'::timestamptz
		  AND first_seen < '2026-01-01T00:00:00Z'::timestamptz
		ORDER BY last_seen, id LIMIT 10000`)
	if !strings.Contains(plan, "idx_tx_activity") {
		t.Errorf("batch select should be able to use idx_tx_activity, plan was:\n%s", plan)
	}
	if strings.Contains(plan, "Seq Scan on transmissions") {
		t.Errorf("batch select should not need a full scan, plan was:\n%s", plan)
	}
}

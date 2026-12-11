package main

import (
	"context"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/prometheus/client_golang/prometheus"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/retention"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func newTestRunner(t *testing.T, db *database.DB, schedule config.Schedule) *Runner {
	t.Helper()
	return &Runner{db: db, schedule: schedule, metrics: NewMetrics(prometheus.NewRegistry()), options: database.RollupOptions{ActiveWindow: 141 * time.Hour}}
}

func TestRunRollupCreatesTheWatermarkAndRunsAgain(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})

	now := time.Now().UTC()
	if err := r.RunRollup(ctx, now); err != nil {
		t.Fatal(err)
	}
	first, found, err := db.RollupWatermark(ctx)
	if err != nil || !found {
		t.Fatalf("watermark found=%v err=%v", found, err)
	}
	if err := r.RunRollup(ctx, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	second, _, err := db.RollupWatermark(ctx)
	if err != nil || second.Before(first) {
		t.Fatalf("watermark moved back from %s to %s (err %v)", first, second, err)
	}
}

func TestRunRollupRejectsOptionsThatAreNotPositive(t *testing.T) {
	db := dbtest.New(t)
	r := &Runner{db: db, metrics: NewMetrics(prometheus.NewRegistry()), options: database.RollupOptions{}}
	if err := r.RunRollup(dbtest.TestCtx(t), time.Now().UTC()); err == nil {
		t.Fatal("a zero active window was accepted")
	}
}

func TestRunNeighborsRebuildsTodaysEdges(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})
	now := time.Now().UTC()
	origin := "0f" + strings.Repeat("0", 62)
	name := "ob"
	observer, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: "e100" + strings.Repeat("0", 60), Name: &name, IATA: "BRU", LastSeen: now, IngestNow: now})
	if err != nil {
		t.Fatalf("observer: %v", err)
	}
	id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash: "ad001", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
		Advert: &nodes.Input{PublicKey: origin, Name: "n", Role: types.RoleCompanion, RxTime: now, IngestNow: now},
	}, now)
	if err != nil || !isNew {
		t.Fatalf("packet: isNew=%v err=%v", isNew, err)
	}
	if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
		TransmissionID: id, ObserverIdx: &observer, Timestamp: now}, nil, nil); err != nil || !inserted {
		t.Fatalf("observation: inserted=%v err=%v", inserted, err)
	}

	if err := r.RunNeighbors(ctx, now); err != nil {
		t.Fatal(err)
	}
	if got := dbtest.CountRows(t, db, "neighbor_links_daily"); got != 1 {
		t.Fatalf("neighbor link rows = %d, want 1", got)
	}
	if err := r.RunNeighbors(ctx, now); err != nil {
		t.Fatal(err)
	}
	if got := dbtest.CountRows(t, db, "neighbor_links_daily"); got != 1 {
		t.Fatalf("neighbor link rows after a second run = %d, want 1", got)
	}
}

func TestRefreshNodeRegionsOnAnEmptyDatabase(t *testing.T) {
	db := dbtest.New(t)
	r := newTestRunner(t, db, config.Schedule{})
	if err := r.RefreshNodeRegions(dbtest.TestCtx(t), time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
}

func TestStartRunsTheRollupAtOnceAndStops(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{Rollup: 10 * time.Millisecond, Neighbors: 10 * time.Millisecond, NodeRegions: 10 * time.Millisecond,
		ScopeAudit: 10 * time.Millisecond, ScopeAuditWeek: 10 * time.Millisecond, Retention: 10 * time.Millisecond})

	stop := r.Start(ctx)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, found, err := db.RollupWatermark(ctx); err != nil {
			t.Fatal(err)
		} else if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the runner did not create rollup_state within 10 seconds")
		}
		time.Sleep(20 * time.Millisecond)
	}

	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("stop did not return")
	}
}

func TestRunsAreRecordedInTheMetrics(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	reg := prometheus.NewRegistry()
	r := newTestRunner(t, db, config.Schedule{})
	r.metrics = NewMetrics(reg)

	now := time.Now().UTC()
	if err := r.RunRollup(ctx, now); err != nil {
		t.Fatal(err)
	}
	if err := r.RunNeighbors(ctx, now); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.RunNeighbors(cancelled, now); err == nil {
		t.Fatal("a cancelled run must fail")
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]float64{}
	var lastSuccess, behind float64
	for _, f := range families {
		for _, m := range f.GetMetric() {
			switch f.GetName() {
			case "corescope_analytics_job_runs_total":
				key := ""
				for _, l := range m.GetLabel() {
					key += l.GetValue() + "/"
				}
				counts[key] = m.GetCounter().GetValue()
			case "corescope_analytics_job_last_success_timestamp_seconds":
				lastSuccess = m.GetGauge().GetValue()
			case "corescope_analytics_rollup_behind_seconds":
				behind = m.GetGauge().GetValue()
			}
		}
	}
	if counts["ok/rollup/"] != 1 || counts["ok/neighbors/"] != 1 || counts["stopped/neighbors/"] != 1 {
		t.Errorf("run counts = %v", counts)
	}
	if lastSuccess < float64(now.Unix()) {
		t.Errorf("last success = %v, want at least %d", lastSuccess, now.Unix())
	}
	if behind <= 0 {
		t.Errorf("rollup behind = %v, want a positive lag from the watermark", behind)
	}
}

func TestNewRunnerTakesTheActiveWindowFromTheNodesSetting(t *testing.T) {
	for _, c := range []struct {
		name   string
		config string
		want   time.Duration
	}{
		{"set", `{"nodes":{"activeWindowHours":24}}`, 24 * time.Hour},
		{"unset", `{}`, 141 * time.Hour},
	} {
		cfg, _, err := config.Parse([]byte(c.config))
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		r := NewRunner(nil, cfg, NewMetrics(prometheus.NewRegistry()))
		if r.options.ActiveWindow != c.want {
			t.Errorf("%s: active window = %s, want %s", c.name, r.options.ActiveWindow, c.want)
		}
	}
}

func TestRunScopeAuditStoresEachWindowItIsGiven(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})
	now := time.Now().UTC().Truncate(time.Microsecond) // what the column holds

	if err := r.RunScopeAudit(ctx, now, scopes.Window1h, scopes.Window24h); err != nil {
		t.Fatal(err)
	}
	for _, window := range []scopes.Window{scopes.Window1h, scopes.Window24h} {
		audit, found, err := db.ScopeAudit(ctx, window)
		if err != nil || !found || !audit.ComputedAt.Equal(now) {
			t.Errorf("%s: found=%v computedAt=%v err=%v, want stored at %v", window, found, audit.ComputedAt, err, now)
		}
	}
	if _, found, err := db.ScopeAudit(ctx, scopes.Window7d); err != nil || found {
		t.Errorf("7d: found=%v err=%v, want it left alone", found, err)
	}
}

func TestRunScopeAuditReportsAnUnknownWindowAndStillRunsTheRest(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})

	err := r.RunScopeAudit(ctx, time.Now().UTC(), scopes.Window("30d"), scopes.Window24h)
	if err == nil {
		t.Fatal("an unknown window was accepted")
	}
	if _, found, ferr := db.ScopeAudit(ctx, scopes.Window24h); ferr != nil || !found {
		t.Errorf("24h found=%v err=%v, want it stored despite the other window failing", found, ferr)
	}
}

func TestRunOnceStoresTheNeighborLinksOfWhatWasHeard(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})
	str := func(v string) *string { return &v }
	at := time.Now().UTC().Add(-10 * time.Minute)

	origin := "0f" + strings.Repeat("0", 62)
	relay := "aa11" + strings.Repeat("0", 60)
	observerKey := "e100" + strings.Repeat("0", 60)
	observer, err := db.CreateOrUpdateObserver(ctx, observers.Input{ID: observerKey, Name: str("ob"), IATA: "BRU", LastSeen: at, IngestNow: at})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateOrUpdateNode(ctx, nodes.Input{PublicKey: relay, Name: "relay", Role: types.RoleRepeater, RxTime: at, IngestNow: at}); err != nil {
		t.Fatal(err)
	}
	id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash: "ee001", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
		Advert: &nodes.Input{PublicKey: origin, Name: "o", Role: types.RoleCompanion, RxTime: at, IngestNow: at},
	}, at)
	if err != nil || !isNew {
		t.Fatalf("packet: isNew=%v err=%v", isNew, err)
	}
	if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
		TransmissionID: id, ObserverIdx: &observer, Timestamp: at.Add(30 * time.Second)},
		[]string{"aa"}, []*string{nil}); err != nil || !inserted {
		t.Fatalf("observation: inserted=%v err=%v", inserted, err)
	}

	now := time.Now().UTC()
	if err := r.RunOnce(ctx, now); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	day := now.Truncate(24 * time.Hour)
	links, err := db.ListNeighborLinks(ctx, day.AddDate(0, 0, -1), day.AddDate(0, 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	if len(links) != 2 {
		t.Fatalf("links = %+v, want the first-hop link origin to relay and the last-hop link relay to observer", links)
	}
	if _, found, err := db.RollupWatermark(ctx); err != nil || !found {
		t.Errorf("the hourly rollup did not run: found=%v err=%v", found, err)
	}
}

func TestRunOnceEstimatesTheNetworkHistoryOfTheDaysBeforeTheFirstSnapshot(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})
	now := time.Now().UTC()
	heardAt := now.AddDate(0, 0, -3).Truncate(24 * time.Hour).Add(9 * time.Hour)
	node := "0f" + strings.Repeat("0", 62)
	if _, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash: "ee002", RawHex: "110002", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
		Advert: &nodes.Input{PublicKey: node, Name: "o", Role: types.RoleCompanion, RxTime: heardAt, IngestNow: heardAt},
	}, heardAt); err != nil || !isNew {
		t.Fatalf("packet: isNew=%v err=%v", isNew, err)
	}

	if err := r.RunOnce(ctx, now); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	var days int
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT count(*) FROM network_nodes_daily WHERE estimated AND day = $1::date`, heardAt).Scan(&days); err != nil || days != 1 {
		t.Errorf("estimated rows for the day of the advert = %d (%v), want 1", days, err)
	}
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT count(*) FROM network_nodes_daily WHERE NOT estimated AND day = $1::date`, now).Scan(&days); err != nil || days != 1 {
		t.Errorf("real rows for today = %d (%v), want 1", days, err)
	}
}

func TestNewRunnerTakesTheRetentionWindowsFromTheConfig(t *testing.T) {
	cfg, _, err := config.Parse([]byte(`{"retention":{"packetDays":90,"metricsDays":10,"clientRxDays":60,"observerDays":30,"observerPurgeDays":90}}`))
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(nil, cfg, NewMetrics(prometheus.NewRegistry()))
	want := retention.Policy{PacketDays: 90, MetricsDays: 10, ClientRxDays: 60,
		Observers: observers.Retention{StaleDays: 30, PurgeDays: 90}}
	if r.retention != want {
		t.Errorf("retention = %+v, want %+v", r.retention, want)
	}
}

func TestRunRetentionDeletesWhatIsOlderThanTheWindowAndIsRecorded(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	reg := prometheus.NewRegistry()
	r := newTestRunner(t, db, config.Schedule{})
	r.metrics = NewMetrics(reg)
	r.retention = retention.Policy{MetricsDays: 30}
	now := time.Now().UTC()

	dbtest.Exec(t, db, `INSERT INTO dropped_packets (hash, reason, dropped_at) VALUES ('old', 'test', $1)`, now.AddDate(0, 0, -60))
	dbtest.Exec(t, db, `INSERT INTO dropped_packets (hash, reason, dropped_at) VALUES ('new', 'test', $1)`, now)

	if err := r.RunRetention(ctx, now); err != nil {
		t.Fatal(err)
	}
	if got := dbtest.CountRows(t, db, "dropped_packets"); got != 1 {
		t.Fatalf("dropped_packets = %d, want only the recent one", got)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var ok float64
	for _, f := range families {
		if f.GetName() != "corescope_analytics_job_runs_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := ""
			for _, l := range m.GetLabel() {
				labels += l.GetValue() + "/"
			}
			if labels == "ok/retention/" {
				ok = m.GetCounter().GetValue()
			}
		}
	}
	if ok != 1 {
		t.Errorf("ok retention runs = %v, want 1", ok)
	}
}

func TestRunRetentionKeepsPacketsWhileRollupStateHasNoRow(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	r := newTestRunner(t, db, config.Schedule{})
	r.retention = retention.Policy{PacketDays: 5}
	now := time.Now().UTC()
	old := now.AddDate(0, 0, -10)

	if _, _, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash: "aa01", RawHex: "AA", RouteType: types.RouteFlood, PayloadType: types.PayloadADVERT, DecodedJSON: "{}",
	}, old); err != nil {
		t.Fatal(err)
	}
	if err := r.RunRetention(ctx, now); err != nil {
		t.Fatal(err)
	}
	if got := dbtest.CountRows(t, db, "transmissions"); got != 1 {
		t.Fatalf("transmissions = %d, want the old one kept: nothing is final before the first rollup", got)
	}
}

func TestRunRetentionReportsAStoppedRun(t *testing.T) {
	db := dbtest.New(t)
	r := newTestRunner(t, db, config.Schedule{})
	r.retention = retention.Policy{MetricsDays: 30}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := r.RunRetention(ctx, time.Now().UTC()); err == nil {
		t.Fatal("a canceled run must fail")
	}
}

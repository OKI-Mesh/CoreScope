package database_test

import (
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Neighbor links: zero-hop, first-hop, mid-hop and last-hop links, one row per day
// and directed pair. Everything here is on 5 March 2026.
func TestRunHourlyRollupBuildsNeighborLinks(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	fl := func(v float64) *float64 { return &v }
	str := func(v string) *string { return &v }

	origin := "0f" + strings.Repeat("0", 62)
	r1 := "aa11" + strings.Repeat("0", 60)
	r2 := "bb22" + strings.Repeat("0", 60)
	r3 := "bb33" + strings.Repeat("0", 60)
	companion := "dd44" + strings.Repeat("0", 60)
	c1 := "cc11" + strings.Repeat("0", 60)
	c2 := "cc22" + strings.Repeat("0", 60)
	e1 := "ee11" + strings.Repeat("0", 60)
	e2 := "ee22" + strings.Repeat("0", 60)

	var observerList [2]int64
	for i, id := range []string{"e100" + strings.Repeat("0", 60), "e200" + strings.Repeat("0", 60)} {
		idx, err := db.CreateOrUpdateObserver(ctx, observers.Input{
			ID: id, Name: str(fmt.Sprintf("ob%d", i+1)), IATA: "BRU", LastSeen: at, IngestNow: at})
		if err != nil {
			t.Fatalf("observer %d: %v", i+1, err)
		}
		observerList[i] = idx
	}
	for _, n := range []struct {
		key  string
		name string
		role types.NodeRole
	}{
		{r2, "r2", types.RoleRepeater}, {r3, "r3", types.RoleRepeater}, {companion, "c", types.RoleCompanion},
		{c1, "c1", types.RoleRepeater}, {c2, "c2", types.RoleRoom}, {e1, "e1", types.RoleRepeater}, {e2, "e2", types.RoleRepeater},
	} {
		if err := db.CreateOrUpdateNode(ctx, nodes.Input{PublicKey: n.key, Name: n.name, Role: n.role, RxTime: at, IngestNow: at}); err != nil {
			t.Fatalf("node %s: %v", n.name, err)
		}
	}

	n := 0
	heard := func(payload, route int, decoded string, advert *nodes.Input, observer int, hops []string, snr, rssi *float64, direction *string) {
		t.Helper()
		n++
		first := at.Add(time.Duration(n) * time.Minute)
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("ff%03d", n), RawHex: fmt.Sprintf("1100%02X", n), RouteType: types.RouteType(route),
			PayloadType: types.PayloadType(payload), DecodedJSON: decoded, Advert: advert,
		}, first)
		if err != nil || !isNew {
			t.Fatalf("packet %d: isNew=%v err=%v", n, isNew, err)
		}
		resolved := make([]*string, len(hops))
		idx := observerList[observer]
		if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
			TransmissionID: id, ObserverIdx: &idx, Direction: direction, SNR: snr, RSSI: rssi, Timestamp: first.Add(10 * time.Second)}, hops, resolved); err != nil || !inserted {
			t.Fatalf("observation %d: inserted=%v err=%v", n, inserted, err)
		}
	}
	advertOf := func(key string, role types.NodeRole) *nodes.Input {
		first := at.Add(time.Duration(n+1) * time.Minute)
		return &nodes.Input{PublicKey: key, Name: "adv", Role: role, RxTime: first, IngestNow: first}
	}
	json := `{"name":"adv"}`
	anon := fmt.Sprintf(`{"srcPubKey":%q}`, origin)

	heard(4, 1, json, advertOf(origin, types.RoleCompanion), 0, nil, fl(5), fl(-90), nil)
	heard(4, 1, json, advertOf(origin, types.RoleCompanion), 0, nil, fl(3), fl(-80), nil)
	heard(4, 1, json, advertOf(origin, types.RoleCompanion), 0, []string{"aa"}, fl(4), fl(-70), nil)
	heard(4, 1, json, advertOf(origin, types.RoleCompanion), 1, []string{"aa", "bb"}, fl(2), fl(-60), nil)
	heard(4, 1, fmt.Sprintf(`{"pubKey":%q}`, strings.ToUpper(origin)), nil, 0, []string{"dd"}, fl(1), nil, nil)
	heard(4, 1, json, advertOf(r1, types.RoleRepeater), 0, []string{"aa"}, fl(6), fl(-50), nil)
	heard(5, 1, "{}", nil, 0, []string{"bb22"}, fl(7), fl(-40), nil)
	heard(9, 1, "{}", nil, 0, []string{"aa"}, fl(8), nil, nil)
	heard(4, 1, json, advertOf(origin, types.RoleCompanion), 0, nil, fl(9), fl(-10), str("tx"))
	heard(4, 2, json, advertOf(origin, types.RoleCompanion), 0, nil, fl(2), fl(-30), nil)
	heard(4, 1, json, advertOf(origin, types.RoleCompanion), 0, nil, nil, nil, nil)
	heard(7, 2, anon, nil, 0, nil, fl(1), nil, nil)
	heard(7, 1, anon, nil, 1, nil, fl(8), fl(-20), nil)
	heard(4, 2, json, advertOf(origin, types.RoleCompanion), 0, []string{"aa"}, fl(5), nil, nil)
	heard(5, 3, "{}", nil, 0, []string{"aa"}, fl(5), nil, nil)
	heard(5, 1, "{}", nil, 0, []string{"cc", "ee"}, fl(2), fl(-55), nil)

	want := map[string][]string{
		"links": {
			"first_hop|0f00|-|-|dd|-|-|1|1|0|-|0|-|10:05:10|10:05:10",
			"first_hop|0f00|aa11|-|aa|-|-|2|2|0|-|0|-|10:03:10|10:04:10",
			"last_hop|-|e100|dd|-|-|-|1|1|1|1|0|-|10:05:10|10:05:10",
			"last_hop|-|e100|ee|-|ee11,ee22|-|1|1|1|2|1|-55|10:16:10|10:16:10",
			"last_hop|-|e200|bb|-|bb22,bb33|-|1|1|1|2|1|-60|10:04:10|10:04:10",
			"last_hop|aa11|e100|aa|-|-|-|2|2|2|10|2|-120|10:03:10|10:06:10",
			"last_hop|bb22|e100|bb22|-|-|-|1|1|1|7|1|-40|10:07:10|10:07:10",
			"mid_hop|-|-|cc|ee|cc11,cc22|ee11,ee22|1|1|0|-|0|-|10:16:10|10:16:10",
			"mid_hop|aa11|-|aa|bb|-|bb22,bb33|1|1|0|-|0|-|10:04:10|10:04:10",
			"zero_hop|0f00|e100|-|-|-|-|4|4|3|10|3|-200|10:01:10|10:11:10",
			"zero_hop|0f00|e200|-|-|-|-|1|1|1|8|1|-20|10:13:10|10:13:10",
		},
	}
	for run := 1; run <= 2; run++ {
		if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		got := map[string][]string{
			"links": rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', l.kind,
					COALESCE(left(l.sender, 4), '-'), COALESCE(left(l.receiver, 4), '-'),
					COALESCE(l.sender_prefix, '-'), COALESCE(l.receiver_prefix, '-'),
					COALESCE((SELECT string_agg(left(c, 4), ',' ORDER BY c) FROM unnest(l.sender_candidates) AS c), '-'),
					COALESCE((SELECT string_agg(left(c, 4), ',' ORDER BY c) FROM unnest(l.receiver_candidates) AS c), '-'),
					l.transmissions, l.observations, l.snr_count, COALESCE(l.snr_sum::text, '-'), l.rssi_count, COALESCE(l.rssi_sum::text, '-'),
					to_char(l.first_seen AT TIME ZONE 'UTC', 'HH24:MI:SS') || '|' || to_char(l.last_seen AT TIME ZONE 'UTC', 'HH24:MI:SS'))
				FROM neighbor_links_daily l
				ORDER BY l.kind, l.sender NULLS FIRST, l.receiver NULLS FIRST, l.sender_prefix NULLS FIRST, l.receiver_prefix NULLS FIRST`),
		}
		mustEqualDimensions(t, got, want)
	}
}

// A packet several observers heard is one transmission and several observations,
// and each end of a link that is not a key is resolved against the other end.
func TestNeighborLinksCountEachTransmissionOnce(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	str := func(v string) *string { return &v }
	fl := func(v float64) *float64 { return &v }
	origin := "0f" + strings.Repeat("0", 62)
	relay := "aa11" + strings.Repeat("0", 60)

	var observerList [3]int64
	for i, id := range []string{"e100" + strings.Repeat("0", 60), "e200" + strings.Repeat("0", 60), "e300" + strings.Repeat("0", 60)} {
		idx, err := db.CreateOrUpdateObserver(ctx, observers.Input{
			ID: id, Name: str(fmt.Sprintf("ob%d", i+1)), IATA: "BRU", LastSeen: at, IngestNow: at})
		if err != nil {
			t.Fatalf("observer %d: %v", i+1, err)
		}
		observerList[i] = idx
	}
	if err := db.CreateOrUpdateNode(ctx, nodes.Input{PublicKey: relay, Name: "relay", Role: types.RoleRepeater, RxTime: at, IngestNow: at}); err != nil {
		t.Fatalf("relay: %v", err)
	}
	id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
		Hash: "ff001", RawHex: "110001", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
		Advert: &nodes.Input{PublicKey: origin, Name: "o", Role: types.RoleCompanion, RxTime: at, IngestNow: at},
	}, at)
	if err != nil || !isNew {
		t.Fatalf("packet: isNew=%v err=%v", isNew, err)
	}
	for i, observer := range observerList {
		idx := observer
		if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
			TransmissionID: id, ObserverIdx: &idx, SNR: fl(float64(i + 1)), Timestamp: at.Add(time.Duration(i+1) * time.Second)},
			[]string{"aa"}, []*string{nil}); err != nil || !inserted {
			t.Fatalf("observation %d: inserted=%v err=%v", i+1, inserted, err)
		}
	}
	if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
		t.Fatalf("rollup: %v", err)
	}
	got := rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s|%s', kind, left(sender, 4), left(receiver, 4), transmissions, observations)
		FROM neighbor_links_daily ORDER BY kind, sender, receiver`)
	want := []string{
		"first_hop|0f00|aa11|1|3",
		"last_hop|aa11|e100|1|1",
		"last_hop|aa11|e200|1|1",
		"last_hop|aa11|e300|1|1",
	}
	mustEqualDimensions(t, map[string][]string{"links": got}, map[string][]string{"links": want})
}

// The Go resolver and the rollup name the same node for every hop prefix.
func TestNeighborsPrefixesAgreeWithTheRollup(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	str := func(v string) *string { return &v }

	keys := map[string]types.NodeRole{
		"aa11" + strings.Repeat("0", 60): types.RoleRepeater,
		"aa12" + strings.Repeat("0", 60): types.RoleRoom,
		"bb22" + strings.Repeat("0", 60): types.RoleRepeater,
		"cc33" + strings.Repeat("0", 60): types.RoleCompanion,
		"0f" + strings.Repeat("0", 62):   types.RoleRepeater,
	}
	var relays []string
	for key, role := range keys {
		if err := db.CreateOrUpdateNode(ctx, nodes.Input{PublicKey: key, Name: "n", Role: role, RxTime: at, IngestNow: at}); err != nil {
			t.Fatalf("node %.4s: %v", key, err)
		}
		if role.RelaysTraffic() {
			relays = append(relays, key)
		}
	}
	observer, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: "e100" + strings.Repeat("0", 60), Name: str("ob"), IATA: "BRU", LastSeen: at, IngestNow: at})
	if err != nil {
		t.Fatalf("observer: %v", err)
	}

	origin := "0f" + strings.Repeat("0", 62)
	for i, hop := range []string{"aa", "aa11", "aa12", "bb", "bb22", "cc", "cc33", "dd", "0f", "0f00", "aa1", "aa11000000", "aa110000000000000000"} {
		first := at.Add(time.Duration(i+1) * time.Minute)
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("ab%03d", i), RawHex: fmt.Sprintf("1100%02X", i), RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
			Advert: &nodes.Input{PublicKey: origin, Name: "n", Role: types.RoleRepeater, RxTime: first, IngestNow: first},
		}, first)
		if err != nil || !isNew {
			t.Fatalf("packet %d: isNew=%v err=%v", i, isNew, err)
		}
		idx := observer
		if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
			TransmissionID: id, ObserverIdx: &idx, Timestamp: first}, []string{hop}, []*string{nil}); err != nil || !inserted {
			t.Fatalf("observation %d: inserted=%v err=%v", i, inserted, err)
		}
	}
	if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
		t.Fatalf("rollup: %v", err)
	}

	prefixes := neighbors.NewPrefixes(relays, 16)
	rows := rollupQueryStrings(t, db, `SELECT format('%s|%s|%s', CASE WHEN kind = 'first_hop' THEN sender ELSE receiver END, COALESCE(sender_prefix, receiver_prefix),
			COALESCE(CASE WHEN kind = 'first_hop' THEN receiver ELSE sender END, '-'))
		FROM neighbor_links_daily WHERE kind IN ('first_hop', 'last_hop')`)
	seen := map[string]bool{}
	for _, row := range rows {
		parts := strings.Split(row, "|")
		known, hop, stored := parts[0], parts[1], parts[2]
		seen[known[:4]+"|"+hop] = true
		got := "-"
		if r := prefixes.Resolve(hop, known); r.Outcome == neighbors.Resolved {
			got = r.Node
		}
		if got != stored {
			t.Errorf("%.4s with hop %q: rollup stored %.4s, Resolve gave %.4s", known, hop, stored, got)
		}
	}
	for _, hop := range []string{"aa", "aa11", "aa12", "bb", "bb22", "cc", "cc33", "dd", "aa11000000", "aa110000000000000000"} {
		if !seen["e100|"+hop] {
			t.Errorf("no last-hop row for hop %q", hop)
		}
	}
	for _, hop := range []string{"aa", "aa11", "aa12", "bb", "bb22", "cc", "cc33", "dd"} {
		if !seen["0f00|"+hop] {
			t.Errorf("no first-hop row for hop %q", hop)
		}
	}
	if seen["e100|aa1"] || seen["0f00|aa1"] {
		t.Error("a hop of odd length produced a row")
	}
	for _, hop := range []string{"0f", "0f00"} {
		if seen["0f00|"+hop] {
			t.Errorf("first-hop row for the originator's own prefix %q", hop)
		}
	}
}

// The frequent refresh rebuilds the current day, and the day before it just
// after midnight, and leaves older days alone.
func TestRunNeighborRollupRebuildsTodayAndYesterdayJustAfterMidnight(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	str := func(v string) *string { return &v }
	fl := func(v float64) *float64 { return &v }
	origin := "0f" + strings.Repeat("0", 62)
	observerKey := "e100" + strings.Repeat("0", 60)

	now := time.Date(2026, 3, 5, 0, 20, 0, 0, time.UTC)
	observer, err := db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: observerKey, Name: str("ob"), IATA: "BRU", LastSeen: now, IngestNow: now})
	if err != nil {
		t.Fatalf("observer: %v", err)
	}
	for i, first := range []time.Time{
		time.Date(2026, 3, 3, 12, 0, 0, 0, time.UTC),
		time.Date(2026, 3, 4, 23, 50, 0, 0, time.UTC),
		time.Date(2026, 3, 5, 0, 10, 0, 0, time.UTC),
	} {
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("ac%03d", i), RawHex: fmt.Sprintf("1100%02X", i), RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: `{"name":"adv"}`,
			Advert: &nodes.Input{PublicKey: origin, Name: "n", Role: types.RoleCompanion, RxTime: first, IngestNow: first},
		}, first)
		if err != nil || !isNew {
			t.Fatalf("packet %d: isNew=%v err=%v", i, isNew, err)
		}
		idx := observer
		if _, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
			TransmissionID: id, ObserverIdx: &idx, SNR: fl(4), Timestamp: first.Add(time.Second)}, nil, nil); err != nil || !inserted {
			t.Fatalf("observation %d: inserted=%v err=%v", i, inserted, err)
		}
	}

	days := func() []string {
		return rollupQueryStrings(t, db, `SELECT format('%s|%s', day, sum(observations)) FROM neighbor_links_daily GROUP BY day ORDER BY day`)
	}
	run, err := db.RunNeighborRollup(ctx, now)
	if err != nil || run.Skipped || run.Days != 2 {
		t.Fatalf("run = %+v, %v; want 2 days rebuilt", run, err)
	}
	mustEqualDimensions(t, map[string][]string{"days": days()}, map[string][]string{"days": {"2026-03-04|1", "2026-03-05|1"}})

	run, err = db.RunNeighborRollup(ctx, now.Add(2*time.Hour))
	if err != nil || run.Skipped || run.Days != 1 {
		t.Fatalf("later run = %+v, %v; want only today rebuilt", run, err)
	}
	mustEqualDimensions(t, map[string][]string{"days": days()}, map[string][]string{"days": {"2026-03-04|1", "2026-03-05|1"}})
}

func TestRunNeighborRollupSkipsWhileAnotherRunnerHoldsTheLock(t *testing.T) {
	db := dbtest.New(t)
	var run database.RollupRun
	err := pgdb.New(db.Conn().Pool()).InTx(t.Context(), func(q *pgdb.Queries) error {
		held, err := q.TryRollupXactLock(t.Context(), database.RollupLockKey)
		if err != nil || !held {
			return fmt.Errorf("taking the lock: held=%v err=%v", held, err)
		}
		run, err = db.RunNeighborRollup(t.Context(), time.Date(2026, 3, 5, 12, 0, 0, 0, time.UTC))
		return err
	})
	if err != nil || !run.Skipped {
		t.Fatalf("run while locked = %+v, %v; want a skipped run", run, err)
	}
	run, err = db.RunNeighborRollup(t.Context(), time.Date(2026, 3, 5, 12, 0, 0, 0, time.UTC))
	if err != nil || run.Skipped || run.Days != 1 {
		t.Fatalf("run after release = %+v, %v; want one day rebuilt", run, err)
	}
}

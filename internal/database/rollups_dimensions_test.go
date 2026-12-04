package database_test

import (
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// dimensionsFixture is the data behind the additional rollups. All times are
// UTC. Day one is 2 March, "today" is 10 March (rollupNow is 15:20 that day).
//
//	node H   companion, inside the home region (Ohio), advertises at 09:05 and on the 10th
//	node F   companion, outside it (Brussels), advertises at 09:50 and 10:10
//	node R   repeater with no position, the relay in the paths
//	observers o1 (IATA BRU) and o2 (IATA CMH)
type dimensionsFixture struct {
	o1, o2   int64
	o1Pubkey string
	h, f, r  string
}

func seedDimensions(t *testing.T, db *database.DB) dimensionsFixture {
	t.Helper()
	ctx := t.Context()
	at := func(day, hour, minute, second int) time.Time {
		return time.Date(2026, 3, day, hour, minute, second, 0, time.UTC)
	}
	fl := func(v float64) *float64 { return &v }
	in := func(v int) *int { return &v }
	str := func(v string) *string { return &v }

	d := dimensionsFixture{
		o1Pubkey: fmt.Sprintf("%064x", 0x0d00),
		h:        fmt.Sprintf("%064x", 0x0e01),
		f:        fmt.Sprintf("%064x", 0x0e02),
		r:        fmt.Sprintf("%064x", 0x0e03),
	}
	var err error
	if d.o1, err = db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: d.o1Pubkey, Name: str("dim-o1"), IATA: "BRU", LastSeen: at(1, 0, 0, 0), IngestNow: at(1, 0, 0, 0)}); err != nil {
		t.Fatalf("observer o1: %v", err)
	}
	if d.o2, err = db.CreateOrUpdateObserver(ctx, observers.Input{
		ID: fmt.Sprintf("%064x", 0x0d01), Name: str("dim-o2"), IATA: "CMH", LastSeen: at(1, 0, 0, 0), IngestNow: at(1, 0, 0, 0)}); err != nil {
		t.Fatalf("observer o2: %v", err)
	}
	if err := db.CreateOrUpdateNode(ctx, nodes.Input{
		PublicKey: d.r, Name: "relay", Role: types.RoleRepeater,
		RxTime: at(2, 9, 0, 0), IngestNow: at(2, 9, 0, 0)}); err != nil {
		t.Fatalf("node R: %v", err)
	}
	if _, err := db.Conn().Pool().Exec(ctx, `INSERT INTO regions (key, name, kind, boundary, source, loaded_at)
		VALUES ('us-oh-home', 'Ohio box', 'home', ST_GeogFromText('MULTIPOLYGON(((-85.5 38,-83.5 38,-83.5 40,-85.5 40,-85.5 38)))'), 'test', $1)`, at(1, 0, 0, 0)); err != nil {
		t.Fatalf("region: %v", err)
	}

	hAdvert := func(last time.Time) *nodes.Input {
		return &nodes.Input{PublicKey: d.h, Name: "home", Role: types.RoleCompanion,
			Lat: fl(39.1), Lon: fl(-84.5), RxTime: last, IngestNow: last}
	}
	fAdvert := func(last time.Time) *nodes.Input {
		return &nodes.Input{PublicKey: d.f, Name: "far", Role: types.RoleCompanion,
			Lat: fl(50.85), Lon: fl(4.35), RxTime: last, IngestNow: last}
	}
	scope := "#oh"
	advertJSON := func(first time.Time, skew int64, lat, lon float64, name string) string {
		return fmt.Sprintf(`{"timestamp":%d,"lat":%g,"lon":%g,"name":%q}`, first.Unix()-skew, lat, lon, name)
	}
	txs := map[string]int64{}
	for _, tx := range []struct {
		name  string
		input transmissions.Input
		first time.Time
	}{
		{"a", transmissions.Input{Hash: "dd01", RawHex: "1140AA", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: advertJSON(at(2, 9, 5, 0), 2, 39.1, -84.5, "home"), Advert: hAdvert(at(2, 9, 5, 0))}, at(2, 9, 5, 0)},
		{"b", transmissions.Input{Hash: "dd02", RawHex: "1100BB", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), PayloadVersion: 1, DecodedJSON: advertJSON(at(2, 9, 50, 0), -7200, 50.85, 4.35, "far"), Advert: fAdvert(at(2, 9, 50, 0))}, at(2, 9, 50, 0)},
		{"c", transmissions.Input{Hash: "dd03", RawHex: "1100BC", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: advertJSON(at(2, 10, 10, 0), 5, 50.85, 4.35, "far"), Advert: fAdvert(at(2, 10, 10, 0))}, at(2, 10, 10, 0)},
		{"d", transmissions.Input{Hash: "dd04", RawHex: "08AABBCCDD80EE", RouteType: types.RouteType(0), PayloadType: types.PayloadType(5), DecodedJSON: "{}", ChannelHash: "3A", ChannelEncrypted: true, ScopeName: &scope, Code1: "ABCD", Code2: "WXYZ"}, at(2, 11, 0, 0)},
		{"e", transmissions.Input{Hash: "dd05", RawHex: "1100FF", RouteType: types.RouteType(1), PayloadType: types.PayloadType(5), DecodedJSON: `{"channelHashHex":"3a","channel":"#oh","decryptionStatus":"decrypted"}`, ChannelHash: "3A", ChannelEncrypted: true}, at(2, 11, 30, 0)},
		{"f", transmissions.Input{Hash: "dd06", RawHex: "1100CC", RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: advertJSON(at(10, 14, 0, 0), 4000, 39.2, -84.5, "home2"), Advert: hAdvert(at(10, 14, 0, 0))}, at(10, 14, 0, 0)},
		{"g", transmissions.Input{Hash: "dd07", RawHex: "1100DD", RouteType: types.RouteType(1), PayloadType: types.PayloadType(11), DecodedJSON: fmt.Sprintf(`{"ctrlSubtype":"DISCOVER_RESP","ctrlTag":4660,"ctrlPubKey":%q,"ctrlNodeType":2,"ctrlSNR":-5}`, d.r)}, at(3, 8, 0, 0)},
		{"h", transmissions.Input{Hash: "dd08", RawHex: "1100DE", RouteType: types.RouteType(1), PayloadType: types.PayloadType(11), DecodedJSON: `{"ctrlSubtype":"DISCOVER_REQ","ctrlTag":4660,"ctrlFlags":"81","ctrlFilter":4,"ctrlSince":0}`}, at(3, 8, 5, 0)},
		{"i", transmissions.Input{Hash: "dd09", RawHex: "1100DF", RouteType: types.RouteType(1), PayloadType: types.PayloadType(11), DecodedJSON: fmt.Sprintf(`{"ctrlSubtype":"DISCOVER_RESP","ctrlTag":4660,"ctrlPubKey":%q,"ctrlNodeType":2,"ctrlSNR":3}`, d.r[:16])}, at(3, 8, 10, 0)},
	} {
		id, isNew, err := db.CreateOrUpdateTransmission(ctx, tx.input, tx.first)
		if err != nil || !isNew {
			t.Fatalf("transmission %s: isNew=%v err=%v", tx.name, isNew, err)
		}
		txs[tx.name] = id
	}

	for _, o := range []struct {
		tx        string
		observer  int64
		at        time.Time
		snr       *float64
		rssi      *float64
		score     *float64
		direction *string
		hops      []string
		resolved  []*string
	}{
		{"a", d.o1, at(2, 9, 5, 10), fl(5), fl(-90), fl(8), nil, []string{"aa", "bb"}, []*string{&d.r, nil}},
		{"a", d.o2, at(2, 9, 5, 20), fl(2), fl(-80), fl(6), nil, nil, nil},
		{"b", d.o1, at(2, 9, 50, 10), fl(1.5), fl(-100), nil, nil, []string{"cc"}, []*string{&d.r}},
		{"b", d.o2, at(2, 9, 50, 20), nil, fl(-70), nil, nil, nil, nil},
		{"c", d.o1, at(2, 10, 10, 10), fl(3), nil, nil, nil, nil, nil},
		{"d", d.o2, at(2, 11, 0, 10), fl(4), fl(-85), nil, nil, []string{"01", "02", "03"}, []*string{&d.r, &d.r, nil}},
		{"e", d.o2, at(2, 11, 30, 10), fl(6), fl(-75), nil, nil, nil, nil},
		{"g", d.o1, at(3, 8, 0, 10), fl(4), fl(-70), nil, nil, nil, nil},
		{"g", d.o2, at(3, 8, 0, 20), fl(3), fl(-75), nil, nil, nil, nil},
		{"h", d.o1, at(3, 8, 5, 10), nil, nil, nil, nil, nil, nil},
		{"h", d.o2, at(3, 8, 5, 15), nil, nil, nil, str("tx"), nil, nil},
		{"i", d.o1, at(3, 8, 10, 10), fl(6), fl(-65), nil, nil, nil, nil},
		{"f", d.o1, at(10, 14, 0, 10), fl(7), fl(-60), nil, str("rx"), nil, nil},
	} {
		observer := o.observer
		_, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
			TransmissionID: txs[o.tx], ObserverIdx: &observer, Direction: o.direction, SNR: o.snr, RSSI: o.rssi, Score: o.score, PathHash: "", Timestamp: o.at}, o.hops, o.resolved)
		if err != nil || !inserted {
			t.Fatalf("observation of %s: inserted=%v err=%v", o.tx, inserted, err)
		}
	}

	for _, m := range []observers.MetricsInput{
		{ObserverID: d.o1Pubkey, Timestamp: at(2, 9, 10, 0), NoiseFloor: fl(-100), BatteryMv: in(4000), TxAirSecs: in(10), RecvErrors: in(1)},
		{ObserverID: d.o1Pubkey, Timestamp: at(2, 9, 40, 0), NoiseFloor: fl(-90), BatteryMv: in(3900), TxAirSecs: in(20), RecvErrors: in(3)},
		{ObserverID: d.o1Pubkey, Timestamp: at(2, 10, 5, 0), TxAirSecs: in(2)},
	} {
		if err := db.CreateOrUpdateObserverMetrics(ctx, m); err != nil {
			t.Fatalf("observer metrics: %v", err)
		}
	}

	if _, err := db.Conn().Pool().Exec(ctx, `INSERT INTO foreign_heard_hourly (hour, node_pubkey, observer_idx, source, adverts, snr_count, rssi_count)
		VALUES ($1, $2, $3, 'dropped', 4, 0, 0)`, at(2, 9, 0, 0), d.f, d.o1); err != nil {
		t.Fatalf("dropped foreign row: %v", err)
	}
	return d
}

func (d dimensionsFixture) wantTables() map[string][]string {
	o1, o2 := d.o1, d.o2
	return map[string][]string{
		"packet": {
			"2026-03-02 09:00|4|1|-|1|1|1|2|3",
			"2026-03-02 09:00|4|1|-|2|0|1|2|3",
			"2026-03-02 10:00|4|1|-|1|0|1|1|3",
			"2026-03-02 11:00|5|0|#oh|3|0|1|1|7",
			"2026-03-02 11:00|5|1|-|1|0|1|1|3",
			"2026-03-03 08:00|11|1|-|1|0|3|5|9",
			"2026-03-10 14:00|4|1|-|1|0|1|1|3",
		},
		"hop": {
			"2026-03-02 09:00|4|0|2|40000|20000",
			"2026-03-02 09:00|4|1|1|10000|10000",
			"2026-03-02 09:00|4|2|1|10000|10000",
			"2026-03-02 10:00|4|0|1|10000|10000",
			"2026-03-02 11:00|5|0|1|10000|10000",
			"2026-03-02 11:00|5|3|1|10000|10000",
			"2026-03-03 08:00|11|0|5|65000|20000",
			"2026-03-10 14:00|4|0|1|10000|10000",
		},
		"scope_code": {
			"2026-03-02 11:00|0|ABCD|WXYZ|#oh|1|1",
		},
		"observer_score": {
			fmt.Sprintf("2026-03-02 09:00|%d|1|8", o1),
			fmt.Sprintf("2026-03-02 09:00|%d|1|6", o2),
		},
		"observer_type": {
			fmt.Sprintf("2026-03-02|%d|4|-|-|3|3|9.5|1.5|5|2|-190|-100|-90", o1),
			fmt.Sprintf("2026-03-02|%d|4|-|-|2|1|2|2|2|2|-150|-80|-70", o2),
			fmt.Sprintf("2026-03-02|%d|5|#oh|-|1|1|4|4|4|1|-85|-85|-85", o2),
			fmt.Sprintf("2026-03-02|%d|5|-|-|1|1|6|6|6|1|-75|-75|-75", o2),
			fmt.Sprintf("2026-03-03|%d|11|-|-|3|2|10|4|6|2|-135|-70|-65", o1),
			fmt.Sprintf("2026-03-03|%d|11|-|tx|1|0|-|-|-|0|-|-|-", o2),
			fmt.Sprintf("2026-03-03|%d|11|-|-|1|1|3|3|3|1|-75|-75|-75", o2),
			fmt.Sprintf("2026-03-10|%d|4|-|rx|1|1|7|7|7|1|-60|-60|-60", o1),
		},
		"node": {
			fmt.Sprintf("2026-03-02|%s|4|-|1|2|2|7|2|5|2|-170|-90|-80|1|0|2|2|2", d.h),
			fmt.Sprintf("2026-03-02|%s|4|-|2|3|2|4.5|1.5|3|2|-170|-100|-70|2|1|-7195|-7200|5", d.f),
			fmt.Sprintf("2026-03-10|%s|4|-|1|1|1|7|7|7|1|-60|-60|-60|1|1|4000|4000|4000", d.h),
		},
		"discovery": {
			"2026-03-03|DISCOVER_REQ|-|-|1|2|0|-|-|-",
			"2026-03-03|DISCOVER_RESP|0000000000000000|2|1|1|1|3|3|3",
			fmt.Sprintf("2026-03-03|DISCOVER_RESP|%s|2|1|2|1|-5|-5|-5", d.r),
		},
		"discovery_scans": {
			fmt.Sprintf("2026-03-03|4660|1|2|4|true|0|%d|2", o2),
		},
		"discovery_responders": {
			"2026-03-03|4660|0000000000000000|2|1|1|3|3|3",
			fmt.Sprintf("2026-03-03|4660|%s|2|1|1|-5|-5|-5", d.r),
		},
		"neighbors": {
			fmt.Sprintf("2026-03-02|first_hop|%s|-|-|aa|-|-|1|1|0|-|0|-", d.h),
			fmt.Sprintf("2026-03-02|first_hop|%s|-|-|cc|-|-|1|1|0|-|0|-", d.f),
			fmt.Sprintf("2026-03-02|last_hop|-|%s|bb|-|-|-|1|1|1|5|1|-90", d.o1Pubkey),
			fmt.Sprintf("2026-03-02|last_hop|-|%s|cc|-|-|-|1|1|1|1.5|1|-100", d.o1Pubkey),
			fmt.Sprintf("2026-03-02|last_hop|-|%s|03|-|-|-|1|1|1|4|1|-85", fmt.Sprintf("%064x", 0x0d01)),
			fmt.Sprintf("2026-03-02|zero_hop|%s|%s|-|-|-|-|1|1|1|2|1|-80", d.h, fmt.Sprintf("%064x", 0x0d01)),
			fmt.Sprintf("2026-03-02|zero_hop|%s|%s|-|-|-|-|1|1|1|3|0|-", d.f, d.o1Pubkey),
			fmt.Sprintf("2026-03-02|zero_hop|%s|%s|-|-|-|-|1|1|0|-|1|-70", d.f, fmt.Sprintf("%064x", 0x0d01)),
			fmt.Sprintf("2026-03-10|zero_hop|%s|%s|-|-|-|-|1|1|1|7|1|-60", d.h, d.o1Pubkey),
		},
		"scopes": {
			"#oh|2026-03-02 11:00|2026-03-02 11:00",
		},
		"channels": {
			"3A|#oh|2026-03-02 11:30|2026-03-02 11:30",
		},
		"observer_heard": {
			fmt.Sprintf("2026-03-02|%d|%s|1", o1, d.h),
			fmt.Sprintf("2026-03-02|%d|%s|2", o1, d.f),
			fmt.Sprintf("2026-03-02|%d|%s|1", o2, d.h),
			fmt.Sprintf("2026-03-02|%d|%s|1", o2, d.f),
			fmt.Sprintf("2026-03-10|%d|%s|1", o1, d.h),
		},
		"relay": {
			fmt.Sprintf("2026-03-02|%s|4|-|2", d.r),
			fmt.Sprintf("2026-03-02|%s|5|#oh|1", d.r),
		},
		"observer_metrics": {
			fmt.Sprintf("2026-03-02 09:00|%s|2|2|-190|-100|-90|2|7900|3900|4000|10|20|1|3", d.o1Pubkey),
			fmt.Sprintf("2026-03-02 10:00|%s|1|0|-|-|-|0|-|-|-|2|2|-|-", d.o1Pubkey),
		},
		"foreign": {
			fmt.Sprintf("2026-03-02 09:00|%s|%d|dropped|4|0|-|-|0|-|-", d.f, o1),
			fmt.Sprintf("2026-03-02 09:00|%s|%d|stored|1|1|1.5|1.5|1|-100|-100", d.f, o1),
			fmt.Sprintf("2026-03-02 09:00|%s|%d|stored|1|0|-|-|1|-70|-70", d.f, o2),
			fmt.Sprintf("2026-03-02 10:00|%s|%d|stored|1|1|3|3|0|-|-", d.f, o1),
		},
		"node_regions": {
			fmt.Sprintf("%s|BRU|2026-03-02 09:05|2026-03-10 14:00", d.h),
			fmt.Sprintf("%s|CMH|2026-03-02 09:05|2026-03-02 09:05", d.h),
			fmt.Sprintf("%s|BRU|2026-03-02 09:50|2026-03-02 10:10", d.f),
			fmt.Sprintf("%s|CMH|2026-03-02 09:50|2026-03-02 09:50", d.f),
		},
		"network": {
			"2026-03-10|companion|1|2|604800",
			"2026-03-10|repeater|0|1|604800",
		},
		"network_region": {
			"2026-03-10|BRU|companion|1|604800",
			"2026-03-10|CMH|companion|0|604800",
		},
		"scope_match": {
			"2026-03-02|1|0|0|0",
		},
	}
}

func readDimensionTables(t *testing.T, db *database.DB) map[string][]string {
	t.Helper()
	const hour = `to_char(hour AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI')`
	m := func(col string) string { return `COALESCE(` + col + `::text, '-')` }
	q := func(query string) []string { return rollupQueryStrings(t, db, query) }
	return map[string][]string{
		"packet": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s', ` + hour + `, payload_type, route_type, ` + m("scope_name") + `, ` + m("hash_size") + `, payload_version, transmissions, observations, bytes)
			FROM packet_stats_hourly ORDER BY hour, payload_type, route_type, scope_name, hash_size`),
		"hop": q(`SELECT format('%s|%s|%s|%s|%s|%s', ` + hour + `, payload_type, hop_count, observations, delay_sum_ms, delay_max_ms)
			FROM hop_stats_hourly ORDER BY hour, payload_type, hop_count`),
		"scope_code": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s', ` + hour + `, route_type, ` + m("code1") + `, ` + m("code2") + `, ` + m("scope_name") + `, transmissions, observations)
			FROM scope_code_stats_hourly ORDER BY hour, route_type, code1, code2`),
		"observer_score": q(`SELECT format('%s|%s|%s|%s', ` + hour + `, observer_idx, score_count, score_sum)
			FROM observer_stats_hourly WHERE score_count > 0 ORDER BY hour, observer_idx`),
		"observer_type": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', day, observer_idx, payload_type, ` + m("scope_name") + `, ` + m("direction") + `, observations,
			snr_count, ` + m("snr_sum") + `, ` + m("snr_min") + `, ` + m("snr_max") + `, rssi_count, ` + m("rssi_sum") + `, ` + m("rssi_min") + `, ` + m("rssi_max") + `)
			FROM observer_type_stats_daily ORDER BY day, observer_idx, payload_type, scope_name NULLS LAST, direction NULLS LAST`),
		"node": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', day, node_pubkey, payload_type, ` + m("scope_name") + `, transmissions, observations,
			snr_count, ` + m("snr_sum") + `, ` + m("snr_min") + `, ` + m("snr_max") + `, rssi_count, ` + m("rssi_sum") + `, ` + m("rssi_min") + `, ` + m("rssi_max") + `,
			clock_count, clock_off_count, ` + m("clock_skew_sum_s") + `, ` + m("clock_skew_min_s") + `, ` + m("clock_skew_max_s") + `)
			FROM node_stats_daily ORDER BY day, node_pubkey, payload_type`),
		"discovery": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', day, subtype, ` + m("node_pubkey") + `, ` + m("node_type") + `, transmissions, observations,
			ctrl_snr_x4_count, ` + m("ctrl_snr_x4_sum") + `, ` + m("ctrl_snr_x4_min") + `, ` + m("ctrl_snr_x4_max") + `)
			FROM discovery_stats_daily ORDER BY day, subtype, node_pubkey NULLS FIRST`),
		"discovery_scans": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s', day, tag, requests, observers_heard, ` + m("filter") + `, ` + m("prefix_only") + `, ` + m("since") + `, ` + m("requester_observer_idx") + `, responses)
			FROM discovery_scans_daily ORDER BY day, tag`),
		"discovery_responders": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s', day, tag, ` + m("node_pubkey") + `, ` + m("node_type") + `, responses,
			snr_x4_count, ` + m("snr_x4_sum") + `, ` + m("snr_x4_min") + `, ` + m("snr_x4_max") + `)
			FROM discovery_responders_daily ORDER BY day, tag, node_pubkey NULLS FIRST`),
		"node_changes": q(`SELECT format('%s|%s|%s|%s', day, role, added, removed)
			FROM node_changes_daily WHERE day < '2026-06-01' ORDER BY day, role`),
		"node_removed": q(`SELECT format('%s|%s', role, sum(removed))
			FROM node_changes_daily GROUP BY role HAVING sum(removed) > 0 ORDER BY role`),
		"trace": q(`SELECT format('%s|%s|%s|%s|%s', day, hash_bytes, route_hops, hops_completed, traces)
			FROM trace_stats_daily ORDER BY day, hash_bytes, route_hops, hops_completed`),
		"neighbors": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', day, kind, ` + m("sender") + `, ` + m("receiver") + `, ` + m("sender_prefix") + `, ` + m("receiver_prefix") + `,
			COALESCE((SELECT string_agg(left(c, 4), ',' ORDER BY c) FROM unnest(sender_candidates) AS c), '-'),
			COALESCE((SELECT string_agg(left(c, 4), ',' ORDER BY c) FROM unnest(receiver_candidates) AS c), '-'), transmissions, observations,
			snr_count, ` + m("snr_sum") + `, rssi_count, ` + m("rssi_sum") + `)
			FROM neighbor_links_daily WHERE kind <> 'trace_hop' ORDER BY day, kind, sender NULLS FIRST, receiver NULLS FIRST, sender_prefix NULLS FIRST, receiver_prefix NULLS FIRST`),
		"trace_links": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', day, ` + m("sender") + `, ` + m("receiver") + `, sender_prefix, receiver_prefix,
			COALESCE((SELECT string_agg(left(c, 4), ',' ORDER BY c) FROM unnest(sender_candidates) AS c), '-'),
			COALESCE((SELECT string_agg(left(c, 4), ',' ORDER BY c) FROM unnest(receiver_candidates) AS c), '-'), transmissions, snr_count, snr_sum, snr_min, snr_max)
			FROM neighbor_links_daily WHERE kind = 'trace_hop' ORDER BY day, sender NULLS FIRST, receiver NULLS FIRST, sender_prefix, receiver_prefix`),
		"scopes": q(`SELECT format('%s|%s|%s', scope_name, to_char(first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'), to_char(last_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'))
			FROM scopes ORDER BY scope_name`),
		"channels": q(`SELECT format('%s|%s|%s|%s', hash_hex, name, to_char(first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'), to_char(last_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'))
			FROM channels ORDER BY hash_hex, name`),
		"observer_heard": q(`SELECT format('%s|%s|%s|%s', day, observer_idx, node_pubkey, adverts)
			FROM observer_heard_daily ORDER BY day, observer_idx, node_pubkey`),
		"relay": q(`SELECT format('%s|%s|%s|%s|%s', day, node_pubkey, payload_type, ` + m("scope_name") + `, observations)
			FROM relay_stats_daily ORDER BY day, node_pubkey, payload_type`),
		"observer_metrics": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', ` + hour + `, observer_id, samples,
			noise_floor_count, ` + m("noise_floor_sum") + `, ` + m("noise_floor_min") + `, ` + m("noise_floor_max") + `,
			battery_mv_count, ` + m("battery_mv_sum") + `, ` + m("battery_mv_min") + `, ` + m("battery_mv_max") + `,
			` + m("tx_air_first") + `, ` + m("tx_air_last") + `, ` + m("recv_errors_first") + `, ` + m("recv_errors_last") + `)
			FROM observer_metrics_hourly ORDER BY hour, observer_id`),
		"foreign": q(`SELECT format('%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s', ` + hour + `, node_pubkey, observer_idx, source, adverts,
			snr_count, ` + m("snr_sum") + `, ` + m("snr_max") + `, rssi_count, ` + m("rssi_sum") + `, ` + m("rssi_max") + `)
			FROM foreign_heard_hourly ORDER BY hour, source, observer_idx`),
		"node_regions": q(`SELECT format('%s|%s|%s|%s', node_pubkey, iata, to_char(first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'),
			to_char(last_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'))
			FROM node_regions ORDER BY node_pubkey, iata`),
		"network": q(`SELECT format('%s|%s|%s|%s|%s', day, role, active_nodes, all_nodes, active_window_secs)
			FROM network_nodes_daily ORDER BY day, role`),
		"network_region": q(`SELECT format('%s|%s|%s|%s|%s', day, iata, role, active_nodes, active_window_secs)
			FROM network_region_nodes_daily ORDER BY day, iata, role`),
		"scope_match": q(`SELECT format('%s|%s|%s|%s|%s', day, unique_matches, explicit_over_derived, ambiguous, none_matches)
			FROM scope_match_daily ORDER BY day`),
	}
}

func mustEqualDimensions(t *testing.T, got, want map[string][]string) {
	t.Helper()
	for name, w := range want {
		if !slices.Equal(got[name], w) {
			t.Errorf("%s:\n got  %q\n want %q", name, got[name], w)
		}
	}
}

func TestRunHourlyRollupBuildsTheAdditionalTables(t *testing.T) {
	db := dbtest.New(t)
	d := seedDimensions(t, db)
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	mustEqualDimensions(t, readDimensionTables(t, db), d.wantTables())
}

func TestRunHourlyRollupTwiceChangesNothingInTheAdditionalTables(t *testing.T) {
	db := dbtest.New(t)
	d := seedDimensions(t, db)
	for i := 0; i < 2; i++ {
		if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
			t.Fatal(err)
		}
		mustEqualDimensions(t, readDimensionTables(t, db), d.wantTables())
	}
}

func TestRunHourlyRollupFindsNothingForeignWithoutAHomeRegion(t *testing.T) {
	db := dbtest.New(t)
	d := seedDimensions(t, db)
	if _, err := db.Conn().Pool().Exec(t.Context(), `DELETE FROM regions`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	got := readDimensionTables(t, db)["foreign"]
	want := []string{fmt.Sprintf("2026-03-02 09:00|%s|%d|dropped|4|0|-|-|0|-|-", d.f, d.o1)}
	if !slices.Equal(got, want) {
		t.Errorf("foreign_heard_hourly:\n got  %q\n want %q", got, want)
	}
}

func TestRunHourlyRollupTreatsTheBufferAsInsideTheHomeRegion(t *testing.T) {
	db := dbtest.New(t)
	d := seedDimensions(t, db)
	// Brussels is about 6,000 km from the Ohio box; a buffer of 7,000 km covers it.
	opts := database.RollupOptions{ActiveWindow: rollupOptions.ActiveWindow, ForeignBufferMeters: 7_000_000}
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, opts); err != nil {
		t.Fatal(err)
	}
	got := readDimensionTables(t, db)["foreign"]
	want := []string{fmt.Sprintf("2026-03-02 09:00|%s|%d|dropped|4|0|-|-|0|-|-", d.f, d.o1)}
	if !slices.Equal(got, want) {
		t.Errorf("foreign_heard_hourly:\n got  %q\n want %q", got, want)
	}
}

func TestRunHourlyRollupRejectsAWatermarkInsideADay(t *testing.T) {
	db := dbtest.New(t)
	seedDimensions(t, db)
	if _, err := db.Conn().Pool().Exec(t.Context(), `INSERT INTO rollup_state (name, rolled_through, updated_at) VALUES ('hourly', $1, $2)`,
		time.Date(2026, 3, 2, 5, 0, 0, 0, time.UTC), rollupNow); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err == nil {
		t.Fatal("a watermark that is not a UTC midnight was accepted")
	}
}

func TestRunHourlyRollupRejectsABadActiveWindow(t *testing.T) {
	db := dbtest.New(t)
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, database.RollupOptions{}); err == nil {
		t.Fatal("a zero active window was accepted")
	}
}

func TestRefreshNodeRegionsAddsTheRegionOfARecentAdvert(t *testing.T) {
	db := dbtest.New(t)
	d := seedDimensions(t, db)
	if err := db.RefreshNodeRegions(t.Context(), time.Date(2026, 3, 10, 14, 5, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	want := []string{fmt.Sprintf("%s|BRU|2026-03-10 14:00|2026-03-10 14:00", d.h)}
	if got := readDimensionTables(t, db)["node_regions"]; !slices.Equal(got, want) {
		t.Errorf("node_regions:\n got  %q\n want %q", got, want)
	}
}

// A response key shorter than 64 characters is a prefix. It becomes the key of
// the one node it matches; with no match or several matches it stays as sent.
func TestDiscoveryRespondersResolveAPrefixToTheOneMatchingNode(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 4, 10, 0, 0, 0, time.UTC)
	keyA := "ab12" + strings.Repeat("0", 60)
	keyB := "ab99" + strings.Repeat("0", 60)
	for _, key := range []string{keyA, keyB} {
		if err := db.CreateOrUpdateNode(ctx, nodes.Input{
			PublicKey: key, Name: "n-" + key[:4], Role: types.RoleRepeater, RxTime: at, IngestNow: at}); err != nil {
			t.Fatalf("node %s: %v", key[:4], err)
		}
	}
	for i, tx := range []struct {
		tag  int
		key  string
		kind int
		snr  int
	}{
		{7, keyA[:16], 2, -4},
		{7, "ab", 3, 8},
		{7, keyB, 2, -8},
		{7, "", 2, 4},
		{8, "ff00000000000000", 2, 12},
		{7, keyA[:16], 2, -12},
	} {
		json := fmt.Sprintf(`{"ctrlSubtype":"DISCOVER_RESP","ctrlTag":%d,"ctrlNodeType":%d,"ctrlSNR":%d}`, tx.tag, tx.kind, tx.snr)
		if tx.key != "" {
			json = fmt.Sprintf(`{"ctrlSubtype":"DISCOVER_RESP","ctrlTag":%d,"ctrlPubKey":%q,"ctrlNodeType":%d,"ctrlSNR":%d}`, tx.tag, tx.key, tx.kind, tx.snr)
		}
		if _, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("ee%02d", i), RawHex: fmt.Sprintf("1100%02X", i), RouteType: types.RouteType(1), PayloadType: types.PayloadType(11), DecodedJSON: json,
		}, at.Add(time.Duration(i)*time.Minute)); err != nil || !isNew {
			t.Fatalf("response %d: isNew=%v err=%v", i, isNew, err)
		}
	}
	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	mustEqualDimensions(t, readDimensionTables(t, db), map[string][]string{
		"discovery": {
			"2026-03-04|DISCOVER_RESP|-|2|1|0|1|4|4|4",
			"2026-03-04|DISCOVER_RESP|ab|3|1|0|1|8|8|8",
			"2026-03-04|DISCOVER_RESP|" + keyA + "|2|2|0|2|-16|-12|-4",
			"2026-03-04|DISCOVER_RESP|" + keyB + "|2|1|0|1|-8|-8|-8",
			"2026-03-04|DISCOVER_RESP|ff00000000000000|2|1|0|1|12|12|12",
		},
		"discovery_responders": {
			"2026-03-04|7|-|2|1|1|4|4|4",
			"2026-03-04|7|ab|3|1|1|8|8|8",
			"2026-03-04|7|" + keyA + "|2|2|2|-16|-12|-4",
			"2026-03-04|7|" + keyB + "|2|1|1|-8|-8|-8",
			"2026-03-04|8|ff00000000000000|2|1|1|12|12|12",
		},
		"discovery_scans": {
			"2026-03-04|7|0|0|-|-|-|-|5",
			"2026-03-04|8|0|0|-|-|-|-|1",
		},
	})
}

// Added counts each node's first_seen day, including nodes removed later, and
// removed counts the day of the delete. The growth curve is the running sum.
func TestNodeChangesCountAddsAndRemovals(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := func(day int) time.Time { return time.Date(2026, 3, day, 9, 0, 0, 0, time.UTC) }
	keys := map[string]string{}
	for _, n := range []struct {
		name string
		role types.NodeRole
		day  int
	}{
		{"n1", types.RoleRepeater, 2},
		{"n2", types.RoleCompanion, 2},
		{"n3", types.RoleRepeater, 4},
		{"n4", types.RoleRepeater, 4},
	} {
		key := fmt.Sprintf("%064x", 0x1000+len(keys))
		keys[n.name] = key
		if err := db.CreateOrUpdateNode(ctx, nodes.Input{PublicKey: key, Name: n.name, Role: n.role, RxTime: at(n.day), IngestNow: at(n.day)}); err != nil {
			t.Fatalf("%s: %v", n.name, err)
		}
	}
	removed, err := db.DeleteNodesByPubkeys(ctx, []string{keys["n2"], keys["n4"]})
	if err != nil || removed != 2 {
		t.Fatalf("removed %d, %v; want 2", removed, err)
	}
	for run := 1; run <= 2; run++ {
		if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		mustEqualDimensions(t, readDimensionTables(t, db), map[string][]string{
			"node_changes": {
				"2026-03-02|companion|1|0",
				"2026-03-02|repeater|1|0",
				"2026-03-04|repeater|2|0",
			},
			"node_removed": {"companion|1", "repeater|1"},
		})
	}
}

// Each SNR a TRACE collects is the link from the previous node on its route to
// the node that measured it; the first has no sender, so it is no link. A trace
// heard as several copies counts once, from its most complete copy, and a hash
// resolves to a node only when exactly one repeater or room starts with it,
// otherwise the row keeps the nodes that could be meant, for either end.
func TestTraceSNRsBecomeLinksFromTheMostCompleteCopy(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	keyA := "aa" + strings.Repeat("0", 62)
	keyB := "bb" + strings.Repeat("0", 62)
	for _, key := range []string{keyA, keyB, "ab01" + strings.Repeat("0", 60), "ab02" + strings.Repeat("0", 60), "ac01" + strings.Repeat("0", 60), "ac02" + strings.Repeat("0", 60)} {
		if err := db.CreateOrUpdateNode(ctx, nodes.Input{PublicKey: key, Name: "n-" + key[:4], Role: types.RoleRepeater, RxTime: at, IngestNow: at}); err != nil {
			t.Fatalf("node %s: %v", key[:4], err)
		}
	}
	for i, tr := range []struct {
		tag   int
		flags int
		path  string
		snrs  string
	}{
		{100, 0, "aabbcc", "[5.25,-3.5]"},
		{100, 0, "aabbcc", "[5.25]"},
		{101, 0, "abaa", "[2.0]"},
		{102, 0, "aabb", "[7.0,-1.5]"},
		{103, 1, "aa00bb00", ""},
		{104, 0, "aaab", "[1.0,2.5]"},
		{105, 0, "abaa", "[3.0,4.0]"},
		{106, 0, "abac", "[1.0,3.5]"},
	} {
		json := fmt.Sprintf(`{"tag":%d,"authCode":1,"traceFlags":%d,"pathData":%q}`, tr.tag, tr.flags, tr.path)
		if tr.snrs != "" {
			json = fmt.Sprintf(`{"tag":%d,"authCode":1,"traceFlags":%d,"pathData":%q,"snrValues":%s}`, tr.tag, tr.flags, tr.path, tr.snrs)
		}
		if _, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("dd%02d", i), RawHex: fmt.Sprintf("2600%02X", i), RouteType: types.RouteType(2), PayloadType: types.PayloadType(9), DecodedJSON: json,
		}, at.Add(time.Duration(i)*time.Minute)); err != nil || !isNew {
			t.Fatalf("trace %d: isNew=%v err=%v", i, isNew, err)
		}
	}
	for run := 1; run <= 2; run++ {
		if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		mustEqualDimensions(t, readDimensionTables(t, db), map[string][]string{
			"trace": {
				"2026-03-05|1|2|1|1",
				"2026-03-05|1|2|2|4",
				"2026-03-05|1|3|2|1",
				"2026-03-05|2|2|0|1",
			},
			"trace_links": {
				"2026-03-05|-|-|ab|ac|ab01,ab02|ac01,ac02|1|1|3.5|3.5|3.5",
				"2026-03-05|-|" + keyA + "|ab|aa|ab01,ab02|-|1|1|4|4|4",
				"2026-03-05|" + keyA + "|-|aa|ab|-|ab01,ab02|1|1|2.5|2.5|2.5",
				"2026-03-05|" + keyA + "|" + keyB + "|aa|bb|-|-|2|2|-5|-3.5|-1.5",
			},
		})
	}
}

func networkHistory(t *testing.T, db *database.DB) (nodes, regions []string) {
	t.Helper()
	nodes = rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s|%s|%s', day, role, active_nodes, all_nodes, active_window_secs, estimated)
		FROM network_nodes_daily ORDER BY day, role`)
	regions = rollupQueryStrings(t, db, `SELECT format('%s|%s|%s|%s|%s|%s', day, iata, role, active_nodes, active_window_secs, estimated)
		FROM network_region_nodes_daily ORDER BY day, iata, role`)
	return nodes, regions
}

func TestBackfillNetworkHistoryEstimatesTheDaysBeforeTheFirstSnapshot(t *testing.T) {
	db := dbtest.New(t)
	seedDimensions(t, db)
	ctx := t.Context()
	if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	gotNodes, gotRegions := networkHistory(t, db)
	if len(gotNodes) != 2 || len(gotRegions) != 2 {
		t.Fatalf("before the backfill: nodes %q regions %q", gotNodes, gotRegions)
	}
	realNodes, realRegions := gotNodes, gotRegions

	run, err := db.BackfillNetworkHistory(ctx, rollupNow, rollupOptions)
	if err != nil || run.Skipped {
		t.Fatalf("BackfillNetworkHistory: %+v, %v", run, err)
	}
	if want := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC); !run.Before.Equal(want) {
		t.Errorf("Before = %s, want %s: the estimates stop at the first real snapshot", run.Before, want)
	}

	// Adverts were heard only on 2 March before the first snapshot: companions H and
	// F, and the relay R, which never advertises, is in the network but not active.
	wantNodes := append([]string{
		"2026-03-02|companion|2|2|604800|t",
		"2026-03-02|repeater|0|1|604800|t",
	}, realNodes...)
	wantRegions := append([]string{
		"2026-03-02|BRU|companion|2|604800|t",
		"2026-03-02|CMH|companion|2|604800|t",
	}, realRegions...)
	nodes, regions := networkHistory(t, db)
	if !slices.Equal(nodes, wantNodes) {
		t.Errorf("network_nodes_daily:\n got  %q\n want %q", nodes, wantNodes)
	}
	if !slices.Equal(regions, wantRegions) {
		t.Errorf("network_region_nodes_daily:\n got  %q\n want %q", regions, wantRegions)
	}

	if _, err := db.BackfillNetworkHistory(ctx, rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	nodes, regions = networkHistory(t, db)
	if !slices.Equal(nodes, wantNodes) || !slices.Equal(regions, wantRegions) {
		t.Errorf("a second backfill changed the history:\n nodes %q\n regions %q", nodes, regions)
	}
}

func TestBackfillNetworkHistoryCountsANodeOnlyInsideTheWindowAndWhileItExisted(t *testing.T) {
	db := dbtest.New(t)
	d := seedDimensions(t, db)
	ctx := t.Context()
	if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	// F is removed on the 5th: it is still in the network, but no longer heard, on
	// 2 March (inside the window of 7 days), and gone from the 5th on.
	if _, err := db.Conn().Pool().Exec(ctx, `INSERT INTO removed_nodes (public_key, removed_at, name, role, first_seen, last_seen, advert_count)
		VALUES ($1, '2026-03-05 12:00:00+00', 'far', 'companion', '2026-03-02 09:50:00+00', '2026-03-02 10:10:00+00', 2)`, d.f); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Conn().Pool().Exec(ctx, `DELETE FROM nodes WHERE public_key = $1`, d.f); err != nil {
		t.Fatal(err)
	}
	if _, err := db.BackfillNetworkHistory(ctx, rollupNow, rollupOptions); err != nil {
		t.Fatal(err)
	}
	nodes, _ := networkHistory(t, db)
	want := "2026-03-02|companion|2|2|604800|t"
	if !slices.Contains(nodes, want) {
		t.Errorf("network_nodes_daily %q lacks %q: a removed node still counts on the days before its removal", nodes, want)
	}

	// The window is counted in whole days, so a 12-hour window still includes the
	// day of the advert itself.
	short := database.RollupOptions{ActiveWindow: 12 * time.Hour}
	if _, err := db.Conn().Pool().Exec(ctx, `DELETE FROM network_nodes_daily WHERE estimated; DELETE FROM network_region_nodes_daily WHERE estimated`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.BackfillNetworkHistory(ctx, rollupNow, short); err != nil {
		t.Fatal(err)
	}
	nodes, _ = networkHistory(t, db)
	if want := "2026-03-02|companion|2|2|43200|t"; !slices.Contains(nodes, want) {
		t.Errorf("with a 12-hour window, network_nodes_daily %q lacks %q", nodes, want)
	}
}

func TestBackfillNetworkHistoryRefusesAWindowShorterThanASecond(t *testing.T) {
	db := dbtest.New(t)
	if _, err := db.BackfillNetworkHistory(t.Context(), rollupNow, database.RollupOptions{}); err == nil {
		t.Fatal("a zero window was accepted")
	}
}

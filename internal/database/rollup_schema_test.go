package database_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestRollupTablesRejectBadRows(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()

	cases := []struct {
		name       string
		statement  string
		constraint string
	}{
		{"packet route type out of range", `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, payload_version, transmissions, observations, bytes) VALUES ('2026-03-01 10:00:00+00', 4, 4, NULL, 0, 1, 1, 0)`, "packet_stats_hourly_route_type_check"},
		{"packet negative transmissions", `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, payload_version, transmissions, observations, bytes) VALUES ('2026-03-01 10:00:00+00', 4, 1, NULL, 0, -1, 0, 0)`, "packet_stats_hourly_transmissions_check"},
		{"packet negative observations", `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, payload_version, transmissions, observations, bytes) VALUES ('2026-03-01 10:00:00+00', 4, 1, NULL, 0, 0, -1, 0)`, "packet_stats_hourly_observations_check"},
		{"observer measured more than it observed", `INSERT INTO observer_stats_hourly (hour, observer_idx, observations, snr_count, snr_sum, snr_min, snr_max, rssi_count) VALUES ('2026-03-01 10:00:00+00', 1, 1, 2, 1, 1, 1, 0)`, "observer_stats_hourly_counts"},
		{"observer snr sum without a count", `INSERT INTO observer_stats_hourly (hour, observer_idx, observations, snr_count, snr_sum, rssi_count) VALUES ('2026-03-01 10:00:00+00', 1, 1, 0, 3, 0)`, "observer_stats_hourly_snr_shape"},
		{"observer snr count without a sum", `INSERT INTO observer_stats_hourly (hour, observer_idx, observations, snr_count, rssi_count) VALUES ('2026-03-01 10:00:00+00', 1, 1, 1, 0)`, "observer_stats_hourly_snr_shape"},
		{"observer rssi minimum without a count", `INSERT INTO observer_stats_hourly (hour, observer_idx, observations, snr_count, rssi_count, rssi_min) VALUES ('2026-03-01 10:00:00+00', 1, 1, 0, 0, -90)`, "observer_stats_hourly_rssi_shape"},
		{"channel negative messages", `INSERT INTO channel_stats_hourly (hour, channel_hash, channel_encrypted, messages) VALUES ('2026-03-01 10:00:00+00', '3A', true, -1)`, "channel_stats_hourly_messages_check"},
		{"packet bucket not on an hour", `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, payload_version, transmissions, observations, bytes) VALUES ('2026-03-01 10:30:00+00', 4, 1, NULL, 0, 1, 1, 0)`, "packet_stats_hourly_hour_utc"},
		{"observer bucket not on an hour", `INSERT INTO observer_stats_hourly (hour, observer_idx, observations, snr_count, rssi_count) VALUES ('2026-03-01 10:00:01+00', 1, 1, 0, 0)`, "observer_stats_hourly_hour_utc"},
		{"channel bucket not on an hour", `INSERT INTO channel_stats_hourly (hour, channel_hash, channel_encrypted, messages) VALUES ('2026-03-01 10:15:00+00', '3A', true, 1)`, "channel_stats_hourly_hour_utc"},
		{"watermark not on an hour", `INSERT INTO rollup_state (name, rolled_through, updated_at) VALUES ('hourly', '2026-03-01 10:30:00+00', now())`, "rollup_state_hour_utc"},
		{"packet hash size of four", `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, hash_size, payload_version, transmissions, observations, bytes) VALUES ('2026-03-01 10:00:00+00', 4, 1, NULL, 4, 0, 1, 1, 0)`, "packet_stats_hourly_hash_size_check"},
		{"packet negative bytes", `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, payload_version, transmissions, observations, bytes) VALUES ('2026-03-01 10:00:00+00', 4, 1, NULL, 0, 1, 1, -1)`, "packet_stats_hourly_bytes_check"},
		{"hop count above what a path byte can carry", `INSERT INTO hop_stats_hourly (hour, payload_type, hop_count, observations, delay_sum_ms, delay_max_ms) VALUES ('2026-03-01 10:00:00+00', 4, 256, 1, 0, 0)`, "hop_stats_hourly_hop_count_check"},
		{"hop bucket not on an hour", `INSERT INTO hop_stats_hourly (hour, payload_type, hop_count, observations, delay_sum_ms, delay_max_ms) VALUES ('2026-03-01 10:30:00+00', 4, 1, 1, 0, 0)`, "hop_stats_hourly_hour_utc"},
		{"scope code on a non-transport route", `INSERT INTO scope_code_stats_hourly (hour, route_type, code1, scope_name, transmissions, observations) VALUES ('2026-03-01 10:00:00+00', 1, 'ABCD', NULL, 1, 1)`, "scope_code_stats_hourly_route_type_check"},
		{"observer metrics noise sum without a count", `INSERT INTO observer_metrics_hourly (hour, observer_id, samples, noise_floor_count, noise_floor_sum, battery_mv_count) VALUES ('2026-03-01 10:00:00+00', 'aa', 1, 0, -90, 0)`, "observer_metrics_hourly_noise_shape"},
		{"observer metrics first without last", `INSERT INTO observer_metrics_hourly (hour, observer_id, samples, noise_floor_count, battery_mv_count, tx_air_first) VALUES ('2026-03-01 10:00:00+00', 'aa', 1, 0, 0, 5)`, "observer_metrics_hourly_pairs"},
		{"foreign source not stored or dropped", `INSERT INTO foreign_heard_hourly (hour, node_pubkey, observer_idx, source, adverts, snr_count, rssi_count) VALUES ('2026-03-01 10:00:00+00', 'aa', 1, 'guess', 1, 0, 0)`, "foreign_heard_hourly_source_check"},
		{"foreign measured more than heard", `INSERT INTO foreign_heard_hourly (hour, node_pubkey, observer_idx, source, adverts, snr_count, snr_sum, snr_max, rssi_count) VALUES ('2026-03-01 10:00:00+00', 'aa', 1, 'stored', 1, 2, 1, 1, 0)`, "foreign_heard_hourly_counts"},
		{"network active above all", `INSERT INTO network_nodes_daily (day, role, active_nodes, all_nodes, active_window_secs) VALUES ('2026-03-01', 'repeater', 3, 2, 604800)`, "network_nodes_daily_check"},
		{"discovery snr sum without a count", `INSERT INTO discovery_stats_daily (day, subtype, transmissions, observations, ctrl_snr_x4_count, ctrl_snr_x4_sum) VALUES ('2026-03-01', 'DISCOVER_REQ', 1, 1, 0, 5)`, "discovery_stats_daily_shape"},
		{"scan tag above 32 bits", `INSERT INTO discovery_scans_daily (day, tag, requests, observers_heard, responses) VALUES ('2026-03-01', 4294967296, 1, 0, 0)`, "discovery_scans_daily_tag_check"},
		{"scan with no request and no response", `INSERT INTO discovery_scans_daily (day, tag, requests, observers_heard, responses) VALUES ('2026-03-01', 1, 0, 0, 0)`, "discovery_scans_daily_seen"},
		{"scan filter without a request", `INSERT INTO discovery_scans_daily (day, tag, requests, observers_heard, filter, responses) VALUES ('2026-03-01', 1, 0, 0, 4, 1)`, "discovery_scans_daily_request_fields"},
		{"scan heard by observers without a request", `INSERT INTO discovery_scans_daily (day, tag, requests, observers_heard, responses) VALUES ('2026-03-01', 1, 0, 2, 1)`, "discovery_scans_daily_request_fields"},
		{"responder snr sum without a count", `INSERT INTO discovery_responders_daily (day, tag, node_pubkey, responses, snr_x4_count, snr_x4_sum) VALUES ('2026-03-01', 1, 'aa', 1, 0, 5)`, "discovery_responders_daily_snr_shape"},
		{"responder measured more than it responded", `INSERT INTO discovery_responders_daily (day, tag, node_pubkey, responses, snr_x4_count, snr_x4_sum, snr_x4_min, snr_x4_max) VALUES ('2026-03-01', 1, 'aa', 1, 2, 5, 5, 5)`, "discovery_responders_daily_counts"},
		{"pair with neither a hash nor a key for the sender", `INSERT INTO node_pair_stats_daily (day, payload_type, dest_hash, transmissions) VALUES ('2026-03-01', 0, 'bb', 1)`, "node_pair_stats_daily_one_source"},
		{"pair with both a hash and a key for the sender", `INSERT INTO node_pair_stats_daily (day, payload_type, src_hash, src_pubkey, dest_hash, transmissions) VALUES ('2026-03-01', 7, 'aa', '` + strings.Repeat("a", 64) + `', 'bb', 1)`, "node_pair_stats_daily_one_source"},
		{"pair with an upper-case hash", `INSERT INTO node_pair_stats_daily (day, payload_type, src_hash, dest_hash, transmissions) VALUES ('2026-03-01', 0, 'AA', 'bb', 1)`, "node_pair_stats_daily_src_hash"},
		{"pair destination of three bytes", `INSERT INTO node_pair_stats_daily (day, payload_type, src_hash, dest_hash, transmissions) VALUES ('2026-03-01', 0, 'aa', 'bbcc', 1)`, "node_pair_stats_daily_dest_hash"},
		{"pair sender key too short", `INSERT INTO node_pair_stats_daily (day, payload_type, src_pubkey, dest_hash, transmissions) VALUES ('2026-03-01', 7, 'aabb', 'bb', 1)`, "node_pair_stats_daily_src_pubkey"},
		{"channel hash in lower case", `INSERT INTO channel_senders_daily (day, channel_hash, sender, messages) VALUES ('2026-03-01', '1a', 'Ann', 1)`, "channel_senders_daily_channel_hash"},
		{"channel sender empty", `INSERT INTO channel_senders_daily (day, channel_hash, sender, messages) VALUES ('2026-03-01', '1A', '', 1)`, "channel_senders_daily_sender"},
		{"ack of a payload type that is not an ack", `INSERT INTO ack_stats_daily (day, payload_type, ack_len, acks) VALUES ('2026-03-01', 4, 4, 1)`, "ack_stats_daily_payload_type"},
		{"ack with a negative attempt", `INSERT INTO ack_stats_daily (day, payload_type, ack_len, attempt, acks) VALUES ('2026-03-01', 3, 5, -1, 1)`, "ack_stats_daily_attempt"},
		{"decode error that is empty", `INSERT INTO decode_errors_daily (day, payload_type, error, packets) VALUES ('2026-03-01', 4, '', 1)`, "decode_errors_daily_error"},
		{"decode error past 200 characters", `INSERT INTO decode_errors_daily (day, payload_type, error, packets) VALUES ('2026-03-01', 4, '` + strings.Repeat("x", 201) + `', 1)`, "decode_errors_daily_error"},
		{"more invalid signatures than transmissions", `INSERT INTO node_stats_daily (day, node_pubkey, payload_type, scope_name, transmissions, observations, snr_count, rssi_count, invalid_signatures) VALUES ('2026-03-01', 'aa', 4, NULL, 1, 1, 0, 0, 2)`, "node_stats_daily_counts"},
		{"trace completed more hops than the route has", `INSERT INTO trace_stats_daily (day, hash_bytes, route_hops, hops_completed, traces) VALUES ('2026-03-01', 1, 2, 3, 1)`, "trace_stats_daily_completed"},
		{"trace hash of three bytes", `INSERT INTO trace_stats_daily (day, hash_bytes, route_hops, hops_completed, traces) VALUES ('2026-03-01', 3, 2, 1, 1)`, "trace_stats_daily_hash_bytes_check"},
		{"node clock sum without a count", `INSERT INTO node_stats_daily (day, node_pubkey, payload_type, transmissions, observations, snr_count, rssi_count, clock_count, clock_skew_sum_s) VALUES ('2026-03-01', 'aa', 4, 1, 1, 0, 0, 0, 5)`, "node_stats_daily_clock_shape"},
		{"node clock off more than counted", `INSERT INTO node_stats_daily (day, node_pubkey, payload_type, transmissions, observations, snr_count, rssi_count, clock_count, clock_off_count, clock_skew_sum_s, clock_skew_min_s, clock_skew_max_s) VALUES ('2026-03-01', 'aa', 4, 1, 1, 0, 0, 1, 2, 5, 5, 5)`, "node_stats_daily_counts"},
		{"observer type measured more than observed", `INSERT INTO observer_type_stats_daily (day, observer_idx, payload_type, observations, snr_count, snr_sum, snr_min, snr_max, rssi_count) VALUES ('2026-03-01', 1, 4, 1, 2, 1, 1, 1, 0)`, "observer_type_stats_daily_counts"},
		{"hop negative delay", `INSERT INTO hop_stats_hourly (hour, payload_type, hop_count, observations, delay_sum_ms, delay_max_ms) VALUES ('2026-03-01 10:00:00+00', 4, 1, 1, -1, 0)`, "hop_stats_hourly_delay_sum_ms_check"},
		{"observer score sum without a count", `INSERT INTO observer_stats_hourly (hour, observer_idx, observations, snr_count, rssi_count, score_count, score_sum) VALUES ('2026-03-01 10:00:00+00', 1, 1, 0, 0, 0, 5)`, "observer_stats_hourly_score_shape"},
		{"channel hash in lowercase", `INSERT INTO channels (hash_hex, name, first_seen, last_seen) VALUES ('3a', '#oh', now(), now())`, "channels_hash_hex_check"},
		{"scope that ends before it starts", `INSERT INTO scopes (scope_name, first_seen, last_seen) VALUES ('#oh', '2026-03-02', '2026-03-01')`, "scopes_check"},
		{"node key in upper case", `INSERT INTO nodes (public_key, name, role, last_seen, first_seen) VALUES ('AABBCCDDEEFF11223344', 'mixed-case-node', 'companion', now(), now())`, "nodes_public_key_lowercase"},
		{"history position out of range", `INSERT INTO node_history (node_pubkey, reported_at, lat, lon) VALUES ('aa', '2026-03-01', 91, 0)`, "node_history_lat_range"},
		{"history latitude without a longitude", `INSERT INTO node_history (node_pubkey, reported_at, lat) VALUES ('aa', '2026-03-01', 1)`, "node_history_position_pair"},
		{"history of a node that does not exist", `INSERT INTO node_history (node_pubkey, reported_at, lat, lon) VALUES ('aa', '2026-03-01', 1, 1)`, "node_history_node_pubkey_fkey"},
		{"history with an empty name", `INSERT INTO node_history (node_pubkey, reported_at, name) VALUES ('aa', '2026-03-01', '')`, "node_history_name_not_empty"},
		{"history with a negative battery", `INSERT INTO node_history (node_pubkey, reported_at, battery_mv) VALUES ('aa', '2026-03-01', -1)`, "node_history_battery_mv_range"},
		{"history row with nothing in it", `INSERT INTO node_history (node_pubkey, reported_at) VALUES ('aa', '2026-03-01')`, "node_history_not_blank"},
		{"region of an unknown kind", `INSERT INTO regions (key, name, kind, boundary, source, loaded_at) VALUES ('x', 'x', 'planet', ST_GeogFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))'), 'test', now())`, "regions_kind_check"},
		{"rollup state with an empty name", `INSERT INTO rollup_state (name, rolled_through, updated_at) VALUES ('', '2026-03-01', now())`, "rollup_state_name_check"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := db.Conn().Pool().Exec(ctx, c.statement)
			if err == nil || !strings.Contains(err.Error(), c.constraint) {
				t.Errorf("err = %v, want a violation of %s", err, c.constraint)
			}
		})
	}
}

func TestPacketStatsDailyKeyTreatsANullScopeAsOneValue(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()

	const insert = `INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, payload_version, transmissions, observations, bytes)
		VALUES ('2026-03-01 10:00:00+00', 4, 1, $1, 0, 1, 1, 0)`
	var noScope *string
	scope := "#oh"
	if _, err := db.Conn().Pool().Exec(ctx, insert, noScope); err != nil {
		t.Fatalf("first unscoped row: %v", err)
	}
	if _, err := db.Conn().Pool().Exec(ctx, insert, noScope); err == nil || !strings.Contains(err.Error(), "idx_packet_stats_hourly_key") {
		t.Errorf("second unscoped row: err = %v, want a violation of idx_packet_stats_hourly_key", err)
	}
	if _, err := db.Conn().Pool().Exec(ctx, insert, &scope); err != nil {
		t.Errorf("the same key with a scope: %v", err)
	}
}

func TestTransmissionNodes(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()

	var id int64
	if err := db.Conn().Pool().QueryRow(ctx,
		`INSERT INTO transmissions (raw_hex, hash, first_seen, last_seen) VALUES ('\x01', 'h1', now(), now()) RETURNING id`).Scan(&id); err != nil {
		t.Fatalf("insert transmission: %v", err)
	}

	for _, bad := range []string{"AA01", ""} {
		_, err := db.Conn().Pool().Exec(ctx, `INSERT INTO transmission_nodes (transmission_id, pubkey) VALUES ($1, $2)`, id, bad)
		if err == nil || !strings.Contains(err.Error(), "transmission_nodes_pubkey_lowercase") {
			t.Errorf("pubkey %q: err = %v, want a violation of transmission_nodes_pubkey_lowercase", bad, err)
		}
	}
	if _, err := db.Conn().Pool().Exec(ctx, `INSERT INTO transmission_nodes (transmission_id, pubkey) VALUES ($1, 'ffff')`, id); err != nil {
		t.Fatalf("a key with no node row must be accepted: %v", err)
	}
	if _, err := db.Conn().Pool().Exec(ctx, `INSERT INTO transmission_nodes (transmission_id, pubkey) VALUES ($1, 'ffff')`, id); err == nil {
		t.Error("the same key twice for one transmission was accepted")
	}
	if _, err := db.Conn().Pool().Exec(ctx, `INSERT INTO transmission_nodes (transmission_id, pubkey) VALUES ($1, 'ffff')`, id+1); err == nil {
		t.Error("a key for a transmission that does not exist was accepted")
	}

	if _, err := db.Conn().Pool().Exec(ctx, `DELETE FROM transmissions WHERE id = $1`, id); err != nil {
		t.Fatalf("delete transmission: %v", err)
	}
	var left int
	if err := db.Conn().Pool().QueryRow(ctx, `SELECT count(*) FROM transmission_nodes`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Errorf("%d transmission_nodes rows survive their transmission, want 0 (ON DELETE CASCADE)", left)
	}
}

func TestPerNodeLookupsHaveAnIndex(t *testing.T) {
	db := dbtest.New(t)

	for _, c := range []struct {
		name, statement, index string
	}{
		{"transmissions that name a node", `SELECT transmission_id FROM transmission_nodes WHERE pubkey = 'aa01' ORDER BY transmission_id DESC LIMIT 50`, "transmission_nodes_pkey"},
		{"the cascade from a transmission", `SELECT pubkey FROM transmission_nodes WHERE transmission_id = 1`, "idx_transmission_nodes_tx"},
		{"observations whose path contains a node", `SELECT id FROM observations WHERE hop_nodes @> ARRAY[5]::integer[]`, "idx_observations_hop_nodes"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if plan := dbtest.ExplainPlan(t, db, c.statement); !strings.Contains(plan, c.index) {
				t.Errorf("plan does not use %s:\n%s", c.index, plan)
			}
		})
	}
}

func TestRollupDayKeysTreatANullScopeAsOneValue(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	for _, c := range []struct{ index, statement string }{
		{"idx_observer_type_stats_daily_key", `INSERT INTO observer_type_stats_daily (day, observer_idx, payload_type, scope_name, observations, snr_count, rssi_count) VALUES ('2026-03-01', 1, 4, NULL, 1, 0, 0)`},
		{"idx_node_stats_daily_key", `INSERT INTO node_stats_daily (day, node_pubkey, payload_type, scope_name, transmissions, observations, snr_count, rssi_count) VALUES ('2026-03-01', 'aa', 4, NULL, 1, 1, 0, 0)`},
		{"idx_node_pair_stats_daily_key", `INSERT INTO node_pair_stats_daily (day, payload_type, src_hash, src_pubkey, dest_hash, transmissions) VALUES ('2026-03-01', 0, 'aa', NULL, 'bb', 1)`},
		{"idx_ack_stats_daily_key", `INSERT INTO ack_stats_daily (day, payload_type, ack_len, attempt, acks) VALUES ('2026-03-01', 3, 4, NULL, 1)`},
		{"idx_relay_stats_daily_key", `INSERT INTO relay_stats_daily (day, node_pubkey, payload_type, scope_name, observations) VALUES ('2026-03-01', 'aa', 4, NULL, 1)`},
		{"idx_discovery_stats_daily_key", `INSERT INTO discovery_stats_daily (day, subtype, node_pubkey, node_type, transmissions, observations, ctrl_snr_x4_count) VALUES ('2026-03-01', 'DISCOVER_REQ', NULL, NULL, 1, 1, 0)`},
		{"idx_discovery_responders_daily_key", `INSERT INTO discovery_responders_daily (day, tag, node_pubkey, node_type, responses, snr_x4_count) VALUES ('2026-03-01', 1, NULL, NULL, 1, 0)`},
		{"idx_neighbor_links_daily_key", `INSERT INTO neighbor_links_daily (day, kind, sender, receiver, transmissions, observations, snr_count, rssi_count, first_seen, last_seen, observers) VALUES ('2026-03-01', 'zero_hop', '` + strings.Repeat("a", 64) + `', '` + strings.Repeat("b", 64) + `', 1, 1, 0, 0, '2026-03-01 10:00:00+00', '2026-03-01 10:00:00+00', ARRAY['` + strings.Repeat("b", 64) + `'])`},
		{"idx_scope_code_stats_hourly_key", `INSERT INTO scope_code_stats_hourly (hour, route_type, code1, scope_name, transmissions, observations) VALUES ('2026-03-01 10:00:00+00', 0, NULL, NULL, 1, 1)`},
	} {
		if _, err := db.Conn().Pool().Exec(ctx, c.statement); err != nil {
			t.Fatalf("%s first row: %v", c.index, err)
		}
		if _, err := db.Conn().Pool().Exec(ctx, c.statement); err == nil || !strings.Contains(err.Error(), c.index) {
			t.Errorf("%s second row: err = %v, want a violation of the key", c.index, err)
		}
	}
}

// transmissions.hash_size is computed in SQL; the ETL computes the same value in
// Go (types.RawFrame.HashSize). They must agree on every frame and route.
func TestTransmissionHashSizeColumnMatchesRawFrameHashSize(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	rx := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	routes := []types.RouteType{types.RouteTransportFlood, types.RouteFlood, types.RouteDirect, types.RouteTransportDirect, types.RouteUnknown}
	frames := []string{"", "11", "1100", "1100AA", "1140AA", "1180AA", "11C0AA", "08AABBCCDD", "08AABBCCDD00", "08AABBCCDD40EE", "08AABBCCDD80EE", "08AABBCCDDC0EE", "0CAABBCCDD40EE"}
	n := 0
	for _, route := range routes {
		for _, rawHex := range frames {
			n++
			id, _, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
				Hash: fmt.Sprintf("%04x", n), RawHex: rawHex, RouteType: route, PayloadType: types.PayloadType(4), DecodedJSON: "{}"}, rx)
			if err != nil {
				t.Fatalf("route %d frame %q: %v", route, rawHex, err)
			}
			var got *int16
			if err := db.Conn().Pool().QueryRow(ctx, `SELECT hash_size FROM transmissions WHERE id = $1`, id).Scan(&got); err != nil {
				t.Fatalf("read hash_size: %v", err)
			}
			frame, err := types.ParseRawFrame(rawHex)
			if err != nil {
				t.Fatal(err)
			}
			want, ok := frame.HashSize(route)
			switch {
			case ok && (got == nil || int(*got) != want):
				t.Errorf("route %d frame %q: column = %v, Go = %d", route, rawHex, got, want)
			case !ok && got != nil:
				t.Errorf("route %d frame %q: column = %d, Go has no size", route, rawHex, *got)
			}
		}
	}
}

func TestNeighborLinksRejectBadRows(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	a := "'" + strings.Repeat("a", 64) + "'"
	b := "'" + strings.Repeat("b", 64) + "'"
	c := "'" + strings.Repeat("c", 64) + "'"
	const unmeasured = "1, 1, 0, NULL, NULL, NULL, 0, NULL, NULL, NULL"
	const noTimes = "'2026-03-01 10:00:00+00', '2026-03-01 10:00:00+00'"
	reported := func(kind, receiver string) string {
		if kind == "'zero_hop'" || kind == "'last_hop'" {
			return "ARRAY[" + receiver + "]"
		}
		return "'{}'"
	}
	observing := func(observers, kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts, times string) string {
		return `INSERT INTO neighbor_links_daily (day, kind, sender, receiver, sender_prefix, receiver_prefix, sender_candidates, receiver_candidates,
			transmissions, observations, snr_count, snr_sum, snr_min, snr_max, rssi_count, rssi_sum, rssi_min, rssi_max, first_seen, last_seen, observers)
			VALUES ('2026-03-01', ` + strings.Join([]string{kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts, times, observers}, ", ") + `)`
	}
	link := func(kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts, times string) string {
		return observing(reported(kind, receiver), kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts, times)
	}
	cases := []struct{ name, statement, constraint string }{
		{"unknown kind", link("'sideways'", a, b, "'aa'", "'bb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_kind"},
		{"zero-hop link with a prefix", link("'zero_hop'", a, b, "NULL", "'aa'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_ends_by_kind"},
		{"first-hop link without a receiver prefix", link("'first_hop'", a, b, "NULL", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_ends_by_kind"},
		{"last-hop link without a sender prefix", link("'last_hop'", a, b, "NULL", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_ends_by_kind"},
		{"mid-hop link with one prefix", link("'mid_hop'", a, "NULL", "'aa'", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_ends_by_kind"},
		{"link naming no one", link("'mid_hop'", "NULL", "NULL", "'aa'", "'bb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_informative"},
		{"link to itself", link("'zero_hop'", a, a, "NULL", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_distinct_ends"},
		{"sender key that does not start with its prefix", link("'mid_hop'", a, "NULL", "'bb'", "'cc'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_sender_matches_prefix"},
		{"receiver key that does not start with its prefix", link("'first_hop'", a, b, "NULL", "'cc'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_receiver_matches_prefix"},
		{"prefixes of different sizes", link("'mid_hop'", "NULL", b, "'aa'", "'bbbb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_prefix_sizes"},
		{"prefix of odd length", link("'first_hop'", a, "NULL", "NULL", "'aaa'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_receiver_prefix"},
		{"sender key in upper case", link("'zero_hop'", "'"+strings.Repeat("A", 64)+"'", b, "NULL", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_sender"},
		{"sender candidates beside a known sender", link("'mid_hop'", a, "NULL", "'aa'", "'bb'", "ARRAY["+b+", "+c+"], '{}'", unmeasured, noTimes), "neighbor_links_daily_sender_candidates_open"},
		{"receiver candidates beside a known receiver", link("'first_hop'", a, b, "NULL", "'bb'", "'{}', ARRAY["+c+", "+c+"]", unmeasured, noTimes), "neighbor_links_daily_receiver_candidates_open"},
		{"a single candidate", link("'first_hop'", a, "NULL", "NULL", "'bb'", "'{}', ARRAY["+c+"]", unmeasured, noTimes), "neighbor_links_daily_candidates_ambiguous"},
		{"sender candidate that is the receiver", link("'last_hop'", "NULL", b, "'aa'", "NULL", "ARRAY["+b+", "+c+"], '{}'", unmeasured, noTimes), "neighbor_links_daily_candidates_exclude_ends"},
		{"receiver candidate that is the sender", link("'first_hop'", a, "NULL", "NULL", "'bb'", "'{}', ARRAY["+a+", "+c+"]", unmeasured, noTimes), "neighbor_links_daily_candidates_exclude_ends"},
		{"candidate that is null", link("'first_hop'", a, "NULL", "NULL", "'bb'", "'{}', ARRAY["+c+", NULL]", unmeasured, noTimes), "neighbor_links_daily_candidates_not_null"},
		{"first-hop link with SNR", link("'first_hop'", a, "NULL", "NULL", "'bb'", "'{}', '{}'", "1, 1, 1, 1, 1, 1, 0, NULL, NULL, NULL", noTimes), "neighbor_links_daily_signal_kind"},
		{"mid-hop link with RSSI", link("'mid_hop'", a, "NULL", "'aa'", "'bb'", "'{}', '{}'", "1, 1, 0, NULL, NULL, NULL, 1, -90, -90, -90", noTimes), "neighbor_links_daily_signal_kind"},
		{"trace-hop link with RSSI", link("'trace_hop'", a, "NULL", "'aa'", "'bb'", "'{}', '{}'", "1, 1, 1, 1, 1, 1, 1, -90, -90, -90", noTimes), "neighbor_links_daily_trace_signal"},
		{"more transmissions than observations", link("'zero_hop'", a, b, "NULL", "NULL", "'{}', '{}'", "2, 1, 0, NULL, NULL, NULL, 0, NULL, NULL, NULL", noTimes), "neighbor_links_daily_counts"},
		{"SNR measured more than observed", link("'last_hop'", "NULL", b, "'aa'", "NULL", "'{}', '{}'", "1, 1, 2, 1, 1, 1, 0, NULL, NULL, NULL", noTimes), "neighbor_links_daily_counts"},
		{"SNR sum without a count", link("'last_hop'", "NULL", b, "'aa'", "NULL", "'{}', '{}'", "1, 1, 0, 1, NULL, NULL, 0, NULL, NULL, NULL", noTimes), "neighbor_links_daily_snr_shape"},
		{"RSSI minimum without a count", link("'last_hop'", "NULL", b, "'aa'", "NULL", "'{}', '{}'", "1, 1, 0, NULL, NULL, NULL, 0, NULL, -90, NULL", noTimes), "neighbor_links_daily_rssi_shape"},
		{"observer that is not a key", observing("ARRAY['zz']", "'first_hop'", a, b, "NULL", "'bb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_observers_keys"},
		{"observer key in upper case", observing("ARRAY['"+strings.Repeat("C", 64)+"']", "'first_hop'", a, b, "NULL", "'bb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_observers_keys"},
		{"observer that is null", observing("ARRAY[NULL]::text[]", "'first_hop'", a, b, "NULL", "'bb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_observers_keys"},
		{"more observers than observations", observing("ARRAY["+a+", "+c+"]", "'first_hop'", a, b, "NULL", "'bb'", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_observers_count"},
		{"trace-hop link with an observer", observing("ARRAY["+c+"]", "'trace_hop'", a, b, "'aa'", "'bb'", "'{}', '{}'", "1, 1, 1, 1, 1, 1, 0, NULL, NULL, NULL", noTimes), "neighbor_links_daily_observers_trace"},
		{"zero-hop link reported by another observer", observing("ARRAY["+c+"]", "'zero_hop'", a, b, "NULL", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_observers_receiver"},
		{"last-hop link with no observer", observing("'{}'", "'last_hop'", a, b, "'aa'", "NULL", "'{}', '{}'", unmeasured, noTimes), "neighbor_links_daily_observers_receiver"},
		{"first seen after last seen", link("'zero_hop'", a, b, "NULL", "NULL", "'{}', '{}'", unmeasured, "'2026-03-01 11:00:00+00', '2026-03-01 10:00:00+00'"), "neighbor_links_daily_seen"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := db.Conn().Pool().Exec(ctx, c.statement)
			if err == nil || !strings.Contains(err.Error(), c.constraint) {
				t.Errorf("err = %v, want a violation of %s", err, c.constraint)
			}
		})
	}
}

func TestNeighborLinksAcceptEachKindWithItsEnds(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	a := "'" + strings.Repeat("a", 64) + "'"
	b := "'" + strings.Repeat("b", 64) + "'"
	c := "'" + strings.Repeat("c", 64) + "'"
	const unmeasured = "1, 1, 0, NULL, NULL, NULL, 0, NULL, NULL, NULL"
	const measured = "1, 1, 1, 5, 5, 5, 1, -90, -90, -90"
	const snrOnly = "1, 1, 1, 5, 5, 5, 0, NULL, NULL, NULL"
	const times = "'2026-03-01 10:00:00+00', '2026-03-01 10:00:00+00'"
	observing := func(observers, kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts string) string {
		return `INSERT INTO neighbor_links_daily (day, kind, sender, receiver, sender_prefix, receiver_prefix, sender_candidates, receiver_candidates,
			transmissions, observations, snr_count, snr_sum, snr_min, snr_max, rssi_count, rssi_sum, rssi_min, rssi_max, first_seen, last_seen, observers)
			VALUES ('2026-03-01', ` + strings.Join([]string{kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts, times, observers}, ", ") + `)`
	}
	link := func(kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts string) string {
		observers := "'{}'"
		if kind == "'zero_hop'" || kind == "'last_hop'" {
			observers = "ARRAY[" + receiver + "]"
		}
		return observing(observers, kind, sender, receiver, senderPrefix, receiverPrefix, candidates, counts)
	}
	for name, statement := range map[string]string{
		"zero hop":                        link("'zero_hop'", a, b, "NULL", "NULL", "'{}', '{}'", measured),
		"first hop resolved":              link("'first_hop'", a, b, "NULL", "'bb'", "'{}', '{}'", unmeasured),
		"first hop with an observer":      observing("ARRAY["+c+"]", "'first_hop'", a, b, "NULL", "'bb'", "'{}', '{}'", unmeasured),
		"mid hop with two observers":      observing("ARRAY["+a+", "+b+"]", "'mid_hop'", a, "NULL", "'aa'", "'bb'", "'{}', ARRAY["+b+", "+c+"]", "2, 2, 0, NULL, NULL, NULL, 0, NULL, NULL, NULL"),
		"first hop with candidates":       link("'first_hop'", a, "NULL", "NULL", "'cc'", "'{}', ARRAY["+b+", "+c+"]", unmeasured),
		"first hop that names no one":     link("'first_hop'", a, "NULL", "NULL", "'dd'", "'{}', '{}'", unmeasured),
		"mid hop with an open receiver":   link("'mid_hop'", a, "NULL", "'aa'", "'bb'", "'{}', ARRAY["+b+", "+c+"]", unmeasured),
		"mid hop with both ends open":     link("'mid_hop'", "NULL", "NULL", "'aa'", "'bb'", "ARRAY["+a+", "+c+"], ARRAY["+b+", "+c+"]", unmeasured),
		"mid hop with one end unmatched":  link("'mid_hop'", "NULL", "NULL", "'aa'", "'bb'", "ARRAY["+a+", "+c+"], '{}'", unmeasured),
		"mid hop with an open sender":     link("'mid_hop'", "NULL", b, "'aa'", "'bb'", "'{}', '{}'", unmeasured),
		"last hop":                        link("'last_hop'", a, b, "'aa'", "NULL", "'{}', '{}'", measured),
		"last hop with an open sender":    link("'last_hop'", "NULL", b, "'cc'", "NULL", "ARRAY["+a+", "+c+"], '{}'", measured),
		"trace hop":                       link("'trace_hop'", a, b, "'aa'", "'bb'", "'{}', '{}'", snrOnly),
		"trace hop with an open receiver": link("'trace_hop'", a, "NULL", "'aaaa'", "'bbbb'", "'{}', ARRAY["+b+", "+c+"]", snrOnly),
		"trace hop with both ends open":   link("'trace_hop'", "NULL", "NULL", "'aa'", "'bb'", "ARRAY["+a+", "+c+"], ARRAY["+b+", "+c+"]", snrOnly),
	} {
		if _, err := db.Conn().Pool().Exec(ctx, statement); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if _, err := db.Conn().Pool().Exec(ctx, "TRUNCATE neighbor_links_daily"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
	}
}

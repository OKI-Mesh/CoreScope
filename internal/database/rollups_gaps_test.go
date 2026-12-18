package database_test

import (
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Who talks to whom, who spoke on each channel, ACK shapes, decode errors and
// bad signatures: each is counted from the packets' decoded fields. Everything
// here is on 5 March 2026.
func TestRunHourlyRollupCountsTheFieldsNoOtherRollupKeeps(t *testing.T) {
	db := dbtest.New(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	keyA := "a1" + strings.Repeat("0", 62)
	sender := "c3" + strings.Repeat("0", 62)
	legacy := "d4" + strings.Repeat("0", 62)

	n := 0
	send := func(payload int, json string) {
		t.Helper()
		n++
		if _, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("ee%03d", n), RawHex: fmt.Sprintf("1100%02X", n), RouteType: types.RouteType(1), PayloadType: types.PayloadType(payload), DecodedJSON: json,
		}, at.Add(time.Duration(n)*time.Minute)); err != nil || !isNew {
			t.Fatalf("packet %d: isNew=%v err=%v", n, isNew, err)
		}
	}
	advert := func(valid string) {
		t.Helper()
		n++
		first := at.Add(time.Duration(n) * time.Minute)
		json := `{"name":"adv"}`
		if valid != "" {
			json = fmt.Sprintf(`{"name":"adv","signatureValid":%s}`, valid)
		}
		if _, isNew, err := db.CreateOrUpdateTransmission(ctx, transmissions.Input{
			Hash: fmt.Sprintf("ee%03d", n), RawHex: fmt.Sprintf("1100%02X", n), RouteType: types.RouteType(1), PayloadType: types.PayloadType(4), DecodedJSON: json,
			Advert: &nodes.Input{PublicKey: keyA, Name: "adv", Role: types.RoleRepeater, RxTime: first, IngestNow: first},
		}, first); err != nil || !isNew {
			t.Fatalf("advert %d: isNew=%v err=%v", n, isNew, err)
		}
	}

	send(0, `{"srcHash":"AA","destHash":"bb"}`)
	send(0, `{"srcHash":"aa","destHash":"bb"}`)
	send(2, `{"srcHash":"aa","destHash":"bb"}`)
	send(8, `{"srcHash":"cc","destHash":"dd"}`)
	send(1, `{"srcHash":"abc","destHash":"dd"}`)
	send(0, `{"error":"too short"}`)
	send(7, fmt.Sprintf(`{"srcPubKey":%q,"destHash":"ee"}`, sender))
	send(7, fmt.Sprintf(`{"ephemeralPubKey":%q,"destHash":"ee"}`, legacy))
	send(7, `{"ephemeralPubKey":"zz","destHash":"ee"}`)

	send(5, `{"channelHashHex":"11","sender":"Ann","text":"hi"}`)
	send(5, `{"channelHashHex":"11","sender":"Ann","text":"again"}`)
	send(5, `{"channelHashHex":"11","sender":"Bob","text":"hello"}`)
	send(5, `{"channelHashHex":"1a","sender":"Ann","text":"other"}`)
	send(5, `{"channelHashHex":"11","decryptionStatus":"no_key"}`)
	send(5, `{"channelHashHex":"11","sender":""}`)
	send(6, `{"channelHashHex":"11","sender":"Cy"}`)

	send(3, `{"ackLen":4}`)
	send(3, `{"ackLen":4}`)
	send(3, `{"ackLen":5,"ackAttempt":1}`)
	send(3, `{"ackLen":6,"ackAttempt":2,"ackRand":9}`)
	send(3, `{"error":"too short"}`)
	send(10, `{"innerAckLen":6,"innerAckAttempt":0}`)
	send(10, `{"remaining":1,"innerType":4}`)

	send(4, `{"error":"too short"}`)
	send(4, `{"error":"too short"}`)
	send(9, `{"error":"too short"}`)
	send(4, `{"error":"`+strings.Repeat("x", 300)+`"}`)
	send(4, `{"error":""}`)

	advert("true")
	advert("false")
	advert("false")
	advert("")

	want := map[string][]string{
		"pairs": {
			"2026-03-05|0|aa|-|bb|2",
			"2026-03-05|2|aa|-|bb|1",
			"2026-03-05|7|-|" + sender + "|ee|1",
			"2026-03-05|7|-|" + legacy + "|ee|1",
			"2026-03-05|8|cc|-|dd|1",
		},
		"senders": {
			"2026-03-05|11|Ann|2",
			"2026-03-05|11|Bob|1",
			"2026-03-05|1A|Ann|1",
		},
		"acks": {
			"2026-03-05|3|4|-|2",
			"2026-03-05|3|5|1|1",
			"2026-03-05|3|6|2|1",
			"2026-03-05|10|6|0|1",
		},
		"errors": {
			"2026-03-05|0|too short|1",
			"2026-03-05|3|too short|1",
			"2026-03-05|4|too short|2",
			"2026-03-05|4|" + strings.Repeat("x", 200) + "|1",
			"2026-03-05|9|too short|1",
		},
		"signatures": {"2026-03-05|" + keyA + "|4|2"},
	}
	for run := 1; run <= 2; run++ {
		if _, err := db.RunHourlyRollup(ctx, rollupNow, rollupOptions); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		m := func(col string) string { return `COALESCE(` + col + `::text, '-')` }
		q := func(query string) []string { return rollupQueryStrings(t, db, query) }
		got := map[string][]string{
			"pairs": q(`SELECT format('%s|%s|%s|%s|%s|%s', day, payload_type, ` + m("src_hash") + `, ` + m("src_pubkey") + `, dest_hash, transmissions)
				FROM node_pair_stats_daily ORDER BY day, payload_type, src_hash NULLS LAST, src_pubkey NULLS LAST, dest_hash`),
			"senders": q(`SELECT format('%s|%s|%s|%s', day, channel_hash, sender, messages)
				FROM channel_senders_daily ORDER BY day, channel_hash, sender`),
			"acks": q(`SELECT format('%s|%s|%s|%s|%s', day, payload_type, ack_len, ` + m("attempt") + `, acks)
				FROM ack_stats_daily ORDER BY day, payload_type, ack_len, attempt NULLS LAST`),
			"errors": q(`SELECT format('%s|%s|%s|%s', day, payload_type, error, packets)
				FROM decode_errors_daily ORDER BY day, payload_type, error`),
			"signatures": q(`SELECT format('%s|%s|%s|%s', day, node_pubkey, transmissions, invalid_signatures)
				FROM node_stats_daily WHERE invalid_signatures > 0 ORDER BY day, node_pubkey`),
		}
		mustEqualDimensions(t, got, want)
	}
}

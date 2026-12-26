package main

import (
	"encoding/json"
	"testing"
	"time"
)

// TestPollerBroadcastNeverSendsNullParsedPath asserts that a live packet carries
// no "_parsedPath": null, at the top level of the message or under "packet".
//
// public/packet-helpers.js getParsedPath returns p._parsedPath whenever it is
// not undefined, so a null is read as an already-parsed empty path. The page
// then never parses path_json, finds no hops, and the live map draws no lines
// while the feed still fills. Absent is how the REST API sends an empty path.
func TestPollerBroadcastNeverSendsNullParsedPath(t *testing.T) {
	ctx := t.Context()
	f := newPollerCursorFixture(t)

	tipTx, err := f.db.GetMaxTransmissionID(ctx)
	if err != nil {
		t.Fatalf("GetMaxTransmissionID: %v", err)
	}
	tipObs, err := f.db.GetMaxObservationID(ctx)
	if err != nil {
		t.Fatalf("GetMaxObservationID: %v", err)
	}

	poller := NewPoller(f.db, f.store, f.hub, 50*time.Millisecond)
	poller.SetCursors(tipTx, tipObs)
	go poller.Start(ctx)
	defer poller.Stop()

	f.insert(t, "aa11bb22cc33dd05", "AA05", time.Now().UTC().Truncate(time.Second))

	var raw []byte
	select {
	case raw = <-f.client.send:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a broadcast")
	}

	var message struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &message); err != nil {
		t.Fatalf("parse broadcast: %v", err)
	}
	nested := map[string]json.RawMessage{}
	if err := json.Unmarshal(message.Data["packet"], &nested); err != nil {
		t.Fatalf("parse data.packet: %v", err)
	}

	for where, fields := range map[string]map[string]json.RawMessage{"data": message.Data, "data.packet": nested} {
		if value, present := fields["_parsedPath"]; present && string(value) == "null" {
			t.Errorf("%s._parsedPath is null; it must be absent or an array of hops", where)
		}
		if value := string(fields["path_json"]); value == "" || value == "null" {
			t.Errorf("%s.path_json is %q; the live page parses its hops from it", where, value)
		}
	}
}

package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
)

// A status message is a sign of life, not a packet: observers.packet_count is
// "Total Packets" on the Observers page and must count packet messages only.
func TestStatusMessageIsNotCountedAsPacket(t *testing.T) {
	store := newTestStore(t)
	source := MQTTSource{Name: "test"}
	ctx := t.Context()

	packetCount := func() int64 {
		t.Helper()
		var n int64
		dbtest.MustScan(t, dbtest.QueryRow(t, store.db, `SELECT packet_count FROM observers WHERE pubkey = $1`, "obs-count"), &n)
		return n
	}

	now := time.Now().UTC().Format(time.RFC3339)
	status := &mockMessage{
		topic:   "meshcore/SJC/obs-count/status",
		payload: []byte(`{"status":"online","origin":"obs-count","timestamp":"` + now + `"}`),
	}
	handleMessage(ctx, store, "test", source, status, nil, nil, &Config{})
	handleMessage(ctx, store, "test", source, status, nil, nil, &Config{})
	if got := packetCount(); got != 0 {
		t.Fatalf("after two status messages packet_count = %d, want 0", got)
	}

	packet := &mockMessage{
		topic:   "meshcore/SJC/obs-count/packets",
		payload: []byte(`{"raw":"0A00D69FD7A5A7475DB07337749AE61FA53A4788E976","SNR":5.5,"RSSI":-100.0,"origin":"obs-count","timestamp":"` + now + `"}`),
	}
	handleMessage(ctx, store, "test", source, packet, nil, nil, &Config{})
	if got := packetCount(); got != 1 {
		t.Fatalf("after one packet message packet_count = %d, want 1", got)
	}

	handleMessage(ctx, store, "test", source, status, nil, nil, &Config{})
	if got := packetCount(); got != 1 {
		t.Fatalf("after a further status message packet_count = %d, want 1", got)
	}
}

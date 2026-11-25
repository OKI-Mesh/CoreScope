package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
)

// Issue #1749 (root-cause fix): /api/mqtt/status must surface
// WatchdogLogDropCount alongside WatchdogLastTickUnix /
// WatchdogPanicCount so external monitoring can distinguish "watchdog
// dead" (stale tick) from "watchdog alive, but its log sink is stuck"
// (ticking normally, drop count climbing) — the actual root cause
// behind the original #1749 production incident, which the #1810
// panic-recovery fix did not address (a blocked write() hangs, it
// does not panic).
func TestMqttStatus_ExposesWatchdogLogDropCount_1749(t *testing.T) {
	srv := &Server{}
	serveIngestorStats(t, srv, ingeststats.Stats{
		SampledAt:            wireTime(time.Date(2026, 7, 18, 12, 30, 0, 0, time.UTC)),
		WatchdogLastTickUnix: 1752841800,
		WatchdogPanicCount:   0,
		WatchdogLogDropCount: 413,
	})
	req := httptest.NewRequest(http.MethodGet, "/api/mqtt/status", nil)
	rec := httptest.NewRecorder()
	srv.handleMqttStatus(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var resp api.MqttStatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v; body=%s", err, rec.Body.String())
	}
	if resp.WatchdogLogDropCount == nil || *resp.WatchdogLogDropCount != 413 {
		t.Errorf("WatchdogLogDropCount = %v, want 413; body=%s", resp.WatchdogLogDropCount, rec.Body.String())
	}
	// Sanity: the two pre-existing watchdog fields must still round-trip
	// alongside the new one (no accidental field clobbering).
	if resp.WatchdogLastTickUnix == nil || *resp.WatchdogLastTickUnix != 1752841800 {
		t.Errorf("WatchdogLastTickUnix = %v, want 1752841800; body=%s", resp.WatchdogLastTickUnix, rec.Body.String())
	}
	// A zero count is left out of the response (the spec marks it optional),
	// so no panics shows up as an absent field.
	if resp.WatchdogPanicCount != nil {
		t.Errorf("WatchdogPanicCount = %v, want absent; body=%s", *resp.WatchdogPanicCount, rec.Body.String())
	}
}

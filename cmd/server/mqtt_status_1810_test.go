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

// PR #1810 round-1: /api/mqtt/status must surface WatchdogLastTickUnix
// and WatchdogPanicCount so external monitoring can detect both a
// wedged watchdog goroutine and a panic-looping watchdog (the loop
// stamps WatchdogLastTickUnix BEFORE per-source work, so a panic on
// every source still advances the tick — the panic counter is the
// distinguishing signal).
func TestMqttStatus_ExposesWatchdogFields_1810(t *testing.T) {
	srv := &Server{}
	serveIngestorStats(t, srv, ingeststats.Stats{
		SampledAt:            wireTime(time.Date(2026, 6, 30, 12, 30, 0, 0, time.UTC)),
		WatchdogLastTickUnix: 1751313000,
		WatchdogPanicCount:   7,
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
	if resp.WatchdogLastTickUnix == nil || *resp.WatchdogLastTickUnix != 1751313000 {
		t.Errorf("WatchdogLastTickUnix = %v, want 1751313000; body=%s", resp.WatchdogLastTickUnix, rec.Body.String())
	}
	if resp.WatchdogPanicCount == nil || *resp.WatchdogPanicCount != 7 {
		t.Errorf("WatchdogPanicCount = %v, want 7; body=%s", resp.WatchdogPanicCount, rec.Body.String())
	}
}

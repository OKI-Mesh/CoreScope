package main

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestParseProcIO_CancelledWriteBytes verifies the parser populates
// cancelled_write_bytes from a synthetic /proc/self/io string. Issue #1120
// lists `cancelledWriteBytesPerSec` as a required surfaced field.
func TestParseProcIO_CancelledWriteBytes(t *testing.T) {
	const sample = `rchar: 1024
wchar: 2048
syscr: 10
syscw: 20
read_bytes: 4096
write_bytes: 8192
cancelled_write_bytes: 1234
`
	var s procIOSample
	parseProcIOInto(bufio.NewScanner(strings.NewReader(sample)), &s)
	if s.cancelledWrite != 1234 {
		t.Errorf("expected cancelledWrite=1234, got %d", s.cancelledWrite)
	}
	if s.readBytes != 4096 {
		t.Errorf("expected readBytes=4096, got %d", s.readBytes)
	}
}

// TestPerfIOEndpoint_ExposesCancelledWriteBytes asserts the JSON payload
// includes the cancelledWriteBytesPerSec field — this was the BLOCKER B1
// gap from PR #1123 review.
func TestPerfIOEndpoint_ExposesCancelledWriteBytes(t *testing.T) {
	_, router := setupTestServer(t)

	req := httptest.NewRequest("GET", "/api/perf/io", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var body map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, ok := body["cancelledWriteBytesPerSec"]; !ok {
		t.Errorf("missing field cancelledWriteBytesPerSec; got: %v", body)
	}
}

// TestPerfIOEndpoint_ExposesIngestorBlock serves a sample with a procIO block
// from a fake ingestor and asserts /api/perf/io surfaces it under `ingestor`.
// Issue #1120: "Both ingestor and server."
func TestPerfIOEndpoint_ExposesIngestorBlock(t *testing.T) {
	srv, router := setupTestServer(t)
	// A fresh sampledAt: the freshness guard (#1167 must-fix #1) drops samples
	// older than a few seconds.
	serveIngestorStats(t, srv, ioStats(time.Now(), 200))
	req := httptest.NewRequest("GET", "/api/perf/io", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	var body map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	ing, ok := body["ingestor"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected ingestor block in response, got: %v", body)
	}
	if v, ok := ing["writeBytesPerSec"].(float64); !ok || v != 200 {
		t.Errorf("expected ingestor.writeBytesPerSec=200, got %v", ing["writeBytesPerSec"])
	}
	if v, ok := ing["cancelledWriteBytesPerSec"].(float64); !ok || v != 50 {
		t.Errorf("expected ingestor.cancelledWriteBytesPerSec=50, got %v", ing["cancelledWriteBytesPerSec"])
	}
}

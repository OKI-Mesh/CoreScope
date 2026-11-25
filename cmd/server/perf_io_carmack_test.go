package main

import (
	"bufio"
	"strings"
	"testing"
	"time"
)

// TestParseProcIO_EmptyDoesNotMarkOK — #1167 Carmack must-fix #6: the
// server-side parser was missing the parsedAny gate the ingestor's parser
// got in must-fix #3 of the original review. Empty/zero-known-key parses
// must NOT be treated as a valid sample, otherwise the next request
// computes a phantom delta against zero counters → bogus huge rate spike.
//
// We assert via the public-ish boolean return that parseProcIOInto must
// now signal whether it parsed any recognised key.
func TestParseProcIO_EmptyDoesNotMarkOK(t *testing.T) {
	var s procIOSample
	ok := parseProcIOInto(bufio.NewScanner(strings.NewReader("")), &s)
	if ok {
		t.Errorf("empty input must produce ok=false, got ok=true (phantom-spike risk)")
	}
}

// TestParseProcIO_NoKnownKeysDoesNotMarkOK — companion to the above for a
// future kernel /proc schema change that drops the keys we recognise.
func TestParseProcIO_NoKnownKeysDoesNotMarkOK(t *testing.T) {
	var s procIOSample
	ok := parseProcIOInto(bufio.NewScanner(strings.NewReader("garbage_key: 42\nother: 99\n")), &s)
	if ok {
		t.Errorf("input without recognised keys must produce ok=false, got ok=true")
	}
}

// TestParseProcIO_ValidSampleMarksOK — positive companion: real input
// MUST mark ok=true with the expected counters.
func TestParseProcIO_ValidSampleMarksOK(t *testing.T) {
	const sample = `rchar: 1024
wchar: 2048
syscr: 10
syscw: 20
read_bytes: 4096
write_bytes: 8192
cancelled_write_bytes: 1234
`
	var s procIOSample
	ok := parseProcIOInto(bufio.NewScanner(strings.NewReader(sample)), &s)
	if !ok {
		t.Fatalf("valid sample must produce ok=true")
	}
	if s.readBytes != 4096 || s.writeBytes != 8192 || s.cancelledWrite != 1234 {
		t.Errorf("unexpected parsed counters: %+v", s)
	}
}

// TestIngestorStats_OneFetchPerTTL: a hot endpoint such as /api/healthz, probed
// by load balancers many times a second, costs the ingestor one request per TTL.
func TestIngestorStats_OneFetchPerTTL(t *testing.T) {
	srv := &Server{}
	f := serveIngestorStats(t, srv, ioStats(time.Now(), 200))
	srv.ingestor = f.client(t, time.Minute)

	for i := 0; i < 5; i++ {
		if got := srv.ingestorIOSample(t.Context()); got == nil {
			t.Fatalf("call %d: got nil, want the sample", i)
		}
	}
	if got := f.Requests.Load(); got != 1 {
		t.Errorf("requests = %d for 5 reads inside the TTL, want 1", got)
	}
}

// TestIngestorStats_RefetchesAfterTTL: the other half of the contract, once the
// TTL has passed the next read sees the ingestor's newer sample.
func TestIngestorStats_RefetchesAfterTTL(t *testing.T) {
	srv := &Server{}
	f := serveIngestorStats(t, srv, ioStats(time.Now(), 200))
	srv.ingestor = f.client(t, 20*time.Millisecond)

	if got := srv.ingestorIOSample(t.Context()); got == nil || got.WriteBytesPerSec != 200 {
		t.Fatalf("first read = %+v, want writeBytesPerSec 200", got)
	}
	f.Latest.Store(ioStats(time.Now(), 300))
	time.Sleep(40 * time.Millisecond)
	if got := srv.ingestorIOSample(t.Context()); got == nil || got.WriteBytesPerSec != 300 {
		t.Fatalf("read after the TTL = %+v, want writeBytesPerSec 300", got)
	}
}

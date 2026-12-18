package main

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingestorapi"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// TestProcIORate_ZeroValuePrevSuppressesRate guards against the phantom-delta
// regression from #1169: when os.Open("/proc/self/io") fails, readProcSelfIO
// now returns a zero-value procIOSnapshot (ok=false, zero time.Time). This
// asserts procIORate returns nil so no inflated rate spike appears for the
// next successful read.
func TestProcIORate_ZeroValuePrevSuppressesRate(t *testing.T) {
	prev := procIOSnapshot{} // zero-value: ok=false, at=zero
	cur := procIOSnapshot{
		at:        time.Now(),
		readBytes: 1024 * 1024 * 100,
		ok:        true,
	}
	if got := procIORate(prev, cur, &types.WireTimeSeconds{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}); got != nil {
		t.Fatalf("expected nil rate when prev is zero-value (os.Open failed), got %+v", got)
	}
}

// TestProcIORate_NormalPath asserts two valid snapshots produce a non-nil rate.
func TestProcIORate_NormalPath(t *testing.T) {
	base := time.Now()
	prev := procIOSnapshot{at: base, readBytes: 0, ok: true}
	cur := procIOSnapshot{at: base.Add(time.Second), readBytes: 1024, ok: true}
	got := procIORate(prev, cur, &types.WireTimeSeconds{Time: time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)})
	if got == nil {
		t.Fatal("expected non-nil rate for valid prev/cur pair")
	}
	if got.ReadBytesPerSec != 1024.0 {
		t.Errorf("ReadBytesPerSec: want 1024.0, got %v", got.ReadBytesPerSec)
	}
}

// pinProcIO makes the sampler read a deterministic /proc/self/io: each call
// advances the counters by a fixed step, with the sample time pinned to 2020 so
// that a timestamp taken from it, instead of from the sampler's tick, cannot
// match the tick's stamp.
func pinProcIO(t *testing.T) {
	t.Helper()
	orig := readProcSelfIOFn
	t.Cleanup(func() { readProcSelfIOFn = orig })
	var calls int64
	readProcSelfIOFn = func() procIOSnapshot {
		calls++
		return procIOSnapshot{
			at:         time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(calls) * time.Second),
			readBytes:  1000 * calls,
			writeBytes: 2000 * calls,
			syscR:      10 * calls,
			syscW:      20 * calls,
			ok:         true,
		}
	}
}

// waitForSample returns the latest sample once it carries a procIO block.
func waitForSample(t *testing.T, latest *ingestorapi.Latest) ingeststats.Stats {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
		if st, ok := latest.Load(); ok && st.ProcIO != nil {
			return st
		}
	}
	t.Fatal("the sampler never stored a sample with a procIO block")
	return ingeststats.Stats{}
}

// TestSampler_ServerReadsWhatTheSamplerStored runs the real sampler behind the
// real stats API and reads it with the client the server uses, so the two sides
// cannot disagree about the sample.
func TestSampler_ServerReadsWhatTheSamplerStored(t *testing.T) {
	store := newTestStore(t)
	store.Stats.TransmissionsInserted.Add(3)
	store.Stats.SignatureDrops.Add(7)
	pinProcIO(t)

	latest := &ingestorapi.Latest{}
	t.Cleanup(StartStatsSampler(store, 50*time.Millisecond, latest))
	waitForSample(t, latest)

	routes, err := ingestorapi.Routes(latest, "tok")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(routes)
	defer srv.Close()
	client, err := ingestorapi.NewClient(srv.URL, "tok", time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.TxInserted != 3 || got.SignatureDrops != 7 {
		t.Errorf("tx_inserted = %d, sig_drops = %d; want 3 and 7", got.TxInserted, got.SignatureDrops)
	}
	if got.SampledAt == nil {
		t.Fatal("sampledAt is missing")
	}
	if age := time.Since(got.SampledAt.Time); age < -2*time.Second || age > 5*time.Second {
		t.Errorf("sampledAt = %v, want a time within the last few seconds", got.SampledAt.Time)
	}
	if got.ProcIO.ReadBytesPerSec != 1000 || got.ProcIO.SyscallsWrite != 20 {
		t.Errorf("procIO = %+v, want 1000 read bytes/s and 20 write syscalls/s", got.ProcIO)
	}
	if at, ok := got.SampleTime(); !ok || time.Since(at) > 5*time.Second {
		t.Errorf("SampleTime() = %v, %v; want a recent time", at, ok)
	}
}

// TestSampler_SampledAtMatchesProcIOSampledAt pins the invariant from #1167
// (Carmack must-fix #5): the sampler captures time.Now() once per tick and uses
// it for both the sample's sampledAt and procIO.sampledAt. The injected reader
// is pinned to 2020, so a regression that stamps procIO from its own snapshot
// time makes the two differ.
func TestSampler_SampledAtMatchesProcIOSampledAt(t *testing.T) {
	store := newTestStore(t)
	pinProcIO(t)
	latest := &ingestorapi.Latest{}
	t.Cleanup(StartStatsSampler(store, 50*time.Millisecond, latest))

	st := waitForSample(t, latest)
	if st.SampledAt == nil || st.ProcIO.SampledAt == nil {
		t.Fatalf("sampledAt = %v, procIO.sampledAt = %v; both must be set", st.SampledAt, st.ProcIO.SampledAt)
	}
	if !st.SampledAt.Equal(st.ProcIO.SampledAt.Time) {
		t.Errorf("sampledAt %v != procIO.sampledAt %v: the sampler stamped them separately", st.SampledAt.Time, st.ProcIO.SampledAt.Time)
	}
}

// TestSampler_PublishesProcIOFields asserts the published sample carries the
// per-process I/O rates issue #1120 requires.
func TestSampler_PublishesProcIOFields(t *testing.T) {
	store := newTestStore(t)
	pinProcIO(t)
	latest := &ingestorapi.Latest{}
	t.Cleanup(StartStatsSampler(store, 50*time.Millisecond, latest))

	io := waitForSample(t, latest).ProcIO
	if io.ReadBytesPerSec <= 0 || io.WriteBytesPerSec <= 0 || io.SyscallsRead <= 0 || io.SyscallsWrite <= 0 {
		t.Errorf("procIO = %+v, want every rate positive", io)
	}
}

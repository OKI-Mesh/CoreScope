package main

import (
	"bufio"
	"os"
	"sync"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingestorapi"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
	"github.com/OKI-Mesh/CoreScope/internal/perfio"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// procIOSnapshot is the raw counter snapshot used to compute per-second rates
// across two consecutive ticks of the stats sampler.
type procIOSnapshot struct {
	at             time.Time
	readBytes      int64
	writeBytes     int64
	cancelledWrite int64
	syscR          int64
	syscW          int64
	ok             bool
}

// readProcSelfIOFn is the package-level hook the writer loop uses to read
// /proc/self/io. Defaults to readProcSelfIO; tests override it to inject
// deterministic counter snapshots without depending on a Linux kernel
// that exposes /proc/self/io (CONFIG_TASK_IO_ACCOUNTING).
var readProcSelfIOFn = readProcSelfIO

// readProcSelfIO parses /proc/self/io. Returns ok=false on non-Linux hosts or
// any read/parse failure (caller skips the procIO block in that case).
func readProcSelfIO() procIOSnapshot {
	f, err := os.Open("/proc/self/io")
	if err != nil {
		return procIOSnapshot{}
	}
	defer f.Close()
	out := procIOSnapshot{at: time.Now()}
	parseProcSelfIOInto(bufio.NewScanner(f), &out)
	return out
}

// parseProcSelfIOInto reads /proc/self/io-shaped key:value lines from sc and
// populates the byte/syscall fields on out. Sets out.ok=true only if at
// least one expected key was successfully parsed (#1167 must-fix #3).
//
// Implementation delegates to perfio.ParseProcIO so the ingestor and the
// server share exactly one parser (Carmack must-fix #7).
func parseProcSelfIOInto(sc *bufio.Scanner, out *procIOSnapshot) {
	var c perfio.Counters
	out.ok = perfio.ParseProcIO(sc, &c)
	out.readBytes = c.ReadBytes
	out.writeBytes = c.WriteBytes
	out.cancelledWrite = c.CancelledWriteBytes
	out.syscR = c.SyscR
	out.syscW = c.SyscW
}

// procIORate computes a per-second rate sample between two procIOSnapshots,
// stamped with sampledAt (Carmack must-fix #5: the writer captures time.Now()
// once per tick and passes the same stamp down, so the snapshot's SampledAt and
// the inner procIO SampledAt cannot drift).
// Returns nil if either snapshot is invalid or the interval is zero.
func procIORate(prev, cur procIOSnapshot, sampledAt *types.WireTimeSeconds) *ingeststats.IOSample {
	if !prev.ok || !cur.ok {
		return nil
	}
	dt := cur.at.Sub(prev.at).Seconds()
	if dt < 0.001 {
		return nil
	}
	return &ingeststats.IOSample{
		ReadBytesPerSec:           float64(cur.readBytes-prev.readBytes) / dt,
		WriteBytesPerSec:          float64(cur.writeBytes-prev.writeBytes) / dt,
		CancelledWriteBytesPerSec: float64(cur.cancelledWrite-prev.cancelledWrite) / dt,
		SyscallsRead:              float64(cur.syscR-prev.syscR) / dt,
		SyscallsWrite:             float64(cur.syscW-prev.syscW) / dt,
		SampledAt:                 sampledAt,
	}
}

// StatsSnapshot reads every ingest counter once and returns them with the
// per-source MQTT state as of at. The stats file and the Prometheus collector
// both call it, so what the server shows and what Prometheus scrapes cannot
// drift apart. SampledAt and ProcIO are left for the file writer, which owns the
// per-tick timestamp and the /proc/self/io deltas.
func (s *Store) StatsSnapshot(at time.Time) ingeststats.Stats {
	return ingeststats.Stats{
		TxInserted:           s.Stats.TransmissionsInserted.Load(),
		ObsInserted:          s.Stats.ObservationsInserted.Load(),
		DuplicateTx:          s.Stats.DuplicateTransmissions.Load(),
		NodeUpserts:          s.Stats.NodeUpserts.Load(),
		ObserverUpserts:      s.Stats.ObserverUpserts.Load(),
		WriteErrors:          s.Stats.WriteErrors.Load(),
		SignatureDrops:       s.Stats.SignatureDrops.Load(),
		WALCommits:           s.Stats.WALCommits.Load(),
		GroupCommitFlushes:   0, // group commit reverted (refs #1129)
		BackfillUpdates:      s.Stats.SnapshotBackfills(),
		SourceLiveness:       SnapshotLivenessClocks(),
		SourceStatuses:       SnapshotSourceStatuses(at),
		WatchdogLastTickUnix: WatchdogLastTickUnix(),
		WatchdogPanicCount:   WatchdogPanicCount(),
		WatchdogLogDropCount: WatchdogLogDropCount(),
	}
}

// StartStatsSampler samples the ingest counters and the process's own I/O every
// interval and stores the result in latest, where the stats API serves it to the
// server. The returned stop function blocks until the sampler has exited. Tests
// that start one must call it, because this goroutine reads package-level hooks
// (readProcSelfIOFn) that a later test may replace, and a sampler left running
// past its own test races with whoever runs next. It is safe to call more than
// once.
func StartStatsSampler(s *Store, interval time.Duration, latest *ingestorapi.Latest) (stop func()) {
	if interval <= 0 {
		interval = time.Second
	}
	done := make(chan struct{})
	stopped := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(stopped)
		t := time.NewTicker(interval)
		defer t.Stop()
		// Track the previous procIO sample so each tick can compute per-second
		// deltas (#1120).
		prevIO := readProcSelfIOFn()
		for {
			select {
			case <-done:
				return
			case <-t.C:
			}
			// Capture time.Now() once per tick (#1167 must-fix #5): the
			// snapshot's SampledAt and procIO.SampledAt must share the same
			// stamp so the freshness guard validates the timestamp the
			// consumer renders.
			tickAt := time.Now().UTC()
			stamp := &types.WireTimeSeconds{Time: tickAt}
			curIO := readProcSelfIOFn()
			ioRate := procIORate(prevIO, curIO, stamp)
			prevIO = curIO
			snap := s.StatsSnapshot(tickAt)
			snap.SampledAt = stamp
			snap.ProcIO = ioRate
			latest.Store(snap)
		}
	}()
	return func() {
		once.Do(func() { close(done) })
		<-stopped
	}
}

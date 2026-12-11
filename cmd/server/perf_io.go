package main

import (
	"bufio"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/perfio"
)

// procIOSample is a snapshot of /proc/self/io counters.
type procIOSample struct {
	at             time.Time
	readBytes      int64
	writeBytes     int64
	cancelledWrite int64
	syscR          int64
	syscW          int64
}

// perfIOTracker keeps the previous sample so handlePerfIO can compute deltas.
var (
	perfIOMu         sync.Mutex
	perfIOLastSample procIOSample
)

// readProcIO parses /proc/self/io. Returns a zero-time sample (at.IsZero())
// on non-Linux, read failure, or when no recognised keys were parsed
// (Carmack must-fix #6 — never publish a phantom-zero counter set, the
// next tick would treat the real counters as a giant delta).
func readProcIO() procIOSample {
	s := procIOSample{at: time.Now()}
	f, err := os.Open("/proc/self/io")
	if err != nil {
		return procIOSample{}
	}
	defer f.Close()
	if !parseProcIOInto(bufio.NewScanner(f), &s) {
		return procIOSample{}
	}
	return s
}

// parseProcIOInto reads /proc/self/io-shaped key:value lines from sc and
// populates the byte/syscall fields on s. Returns true iff at least one
// recognised key was successfully parsed (Carmack must-fix #6).
//
// Implementation delegates to perfio.ParseProcIO — single source of truth
// shared with the ingestor (Carmack must-fix #7; previously two divergent
// copies, which is how the empty-key gate was missing on this side).
func parseProcIOInto(sc *bufio.Scanner, s *procIOSample) bool {
	var c perfio.Counters
	ok := perfio.ParseProcIO(sc, &c)
	s.readBytes = c.ReadBytes
	s.writeBytes = c.WriteBytes
	s.cancelledWrite = c.CancelledWriteBytes
	s.syscR = c.SyscR
	s.syscW = c.SyscW
	return ok
}

// handlePerfIO returns delta-rate disk I/O for the server process (per-second).
// On the first call (no prior sample), rates are zero; subsequent calls
// report the delta divided by elapsed seconds.
func (s *Server) handlePerfIO(w http.ResponseWriter, r *http.Request) {
	cur := readProcIO()
	resp := api.PerfIOResponse{}

	perfIOMu.Lock()
	prev := perfIOLastSample
	perfIOLastSample = cur
	perfIOMu.Unlock()

	if !prev.at.IsZero() {
		dt := cur.at.Sub(prev.at).Seconds()
		if dt < 0.001 {
			dt = 0.001
		}
		resp.ReadBytesPerSec = float64(cur.readBytes-prev.readBytes) / dt
		resp.WriteBytesPerSec = float64(cur.writeBytes-prev.writeBytes) / dt
		resp.CancelledWriteBytesPerSec = float64(cur.cancelledWrite-prev.cancelledWrite) / dt
		resp.SyscallsRead = float64(cur.syscR-prev.syscR) / dt
		resp.SyscallsWrite = float64(cur.syscW-prev.syscW) / dt
	}
	// Ingestor block: the ingestor's own procIO rates, read over the stats API
	// (#1120 follow-up — "Both ingestor and server").
	if ing := s.ingestorIOSample(r.Context()); ing != nil {
		resp.Ingestor = &api.PerfIOSample{
			ReadBytesPerSec:           ing.ReadBytesPerSec,
			WriteBytesPerSec:          ing.WriteBytesPerSec,
			CancelledWriteBytesPerSec: ing.CancelledWriteBytesPerSec,
			SyscallsRead:              ing.SyscallsRead,
			SyscallsWrite:             ing.SyscallsWrite,
			SampledAt:                 ing.SampledAt,
		}
	}
	writeJSON(w, resp)
}

// handlePerfWriteSources reads the ingestor's stats and returns a flat map of
// source-name -> counter, plus the sample timestamp.
func (s *Server) handlePerfWriteSources(w http.ResponseWriter, r *http.Request) {
	out := api.PerfWriteSourcesResponse{Sources: map[string]int64{}}

	st, ok := s.ingestorStats(r.Context())
	if !ok {
		writeJSON(w, out)
		return
	}
	sources := map[string]int64{
		"tx_inserted":        st.TxInserted,
		"tx_dupes":           st.DuplicateTx,
		"obs_inserted":       st.ObsInserted,
		"node_upserts":       st.NodeUpserts,
		"observer_upserts":   st.ObserverUpserts,
		"write_errors":       st.WriteErrors,
		"sig_drops":          st.SignatureDrops,
		"walCommits":         st.WALCommits,
		"groupCommitFlushes": st.GroupCommitFlushes,
	}
	for name, v := range st.BackfillUpdates {
		sources["backfill_"+name] = v
	}
	out.Sources = sources
	out.SampleAt = st.SampledAt
	writeJSON(w, out)
}

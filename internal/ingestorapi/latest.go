// Package ingestorapi is the internal HTTP API the ingestor serves and the
// server calls to read the ingestor's live stats. It replaces a stats file that
// both processes had to share a filesystem to use.
package ingestorapi

import (
	"sync/atomic"

	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
)

// Latest holds the most recent stats sample. The ingestor's sampler stores into
// it about once a second and the handler serves from it.
type Latest struct {
	sample atomic.Pointer[ingeststats.Stats]
}

// Store replaces the sample.
func (l *Latest) Store(st ingeststats.Stats) { l.sample.Store(&st) }

// Load returns the sample, and false before the first one.
func (l *Latest) Load() (ingeststats.Stats, bool) {
	st := l.sample.Load()
	if st == nil {
		return ingeststats.Stats{}, false
	}
	return *st, true
}

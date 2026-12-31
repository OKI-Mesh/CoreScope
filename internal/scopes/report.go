package scopes

import (
	"strings"
	"time"
)

// A /neighbors report is unauthenticated: any MQTT publisher can send one, and
// the sender chooses which node it speaks for, which scopes it claims and what
// time it stamps. What a report may carry is bounded before it reaches the nodes
// table (#2122).
const (
	// MaxConfiguredLen caps a node's normalised scope list, joined by commas.
	// Real repeaters carry a handful of short region names.
	MaxConfiguredLen = 256

	// MaxReportAhead is how far ahead of our clock a report may be stamped and
	// still be accepted: enough for ordinary clock skew. The newest report wins,
	// so one stamped years ahead would otherwise be stored once and then block
	// every genuine later report for that node until the database was edited.
	MaxReportAhead = 5 * time.Minute
)

// ReportedAt is the time an observer stamped on a /neighbors report.
type ReportedAt time.Time

// IsTooFarAhead reports whether the stamp is later than now by more than
// MaxReportAhead.
func (r ReportedAt) IsTooFarAhead(now time.Time) bool {
	return time.Time(r).After(now.Add(MaxReportAhead))
}

// ConfiguredList is the normalised list of region scopes a node has configured.
type ConfiguredList []string

// String is the list as it is stored: names joined by commas.
func (l ConfiguredList) String() string {
	return strings.Join(l, ",")
}

// IsTooLong reports whether the stored form is over MaxConfiguredLen bytes.
func (l ConfiguredList) IsTooLong() bool {
	return len(l.String()) > MaxConfiguredLen
}

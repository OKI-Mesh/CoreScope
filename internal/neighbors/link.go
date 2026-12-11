package neighbors

import "time"

// Signal is the count, sum and range of a measurement over the packets that
// carried it. A Signal with no count has no measurement; its other fields are zero.
type Signal struct {
	Count int64
	Sum   float64
	Min   float64
	Max   float64
}

// Mean is the average measurement, or 0 when nothing was measured.
func (s Signal) Mean() float64 {
	if s.Count == 0 {
		return 0
	}
	return s.Sum / float64(s.Count)
}

// Merge is the Signal of both measurements together.
func (s Signal) Merge(other Signal) Signal {
	switch {
	case other.Count == 0:
		return s
	case s.Count == 0:
		return other
	}
	return Signal{
		Count: s.Count + other.Count,
		Sum:   s.Sum + other.Sum,
		Min:   min(s.Min, other.Min),
		Max:   max(s.Max, other.Max),
	}
}

// Link is one day of a directed link: Sender transmitted and Receiver heard it.
// An end the packet named only by a hop prefix has its key in Sender or Receiver
// when exactly one repeater or room starts with the prefix. When none or several
// do the key is empty and the end's candidates list the several, so a reader can
// pick one later. Both ends of a mid_hop or trace_hop can be unresolved.
type Link struct {
	Day            time.Time
	Kind           Kind
	Sender         string
	Receiver       string
	SenderPrefix   string
	ReceiverPrefix string
	// SenderCandidates and ReceiverCandidates are the nodes an unresolved end
	// could be; they are empty for a resolved end and for a prefix no node has.
	SenderCandidates   []string
	ReceiverCandidates []string
	Transmissions      int64
	Observations       int64
	SNR                Signal
	RSSI               Signal
	FirstSeen          time.Time
	LastSeen           time.Time
	// Observers are the keys of the observers that reported the link that day,
	// sorted. Empty for a trace, which no observer reported.
	Observers []string
}

// Resolved reports whether both ends are known nodes.
func (l Link) Resolved() bool { return l.Sender != "" && l.Receiver != "" }

// Ambiguous reports whether an open end could be any of several nodes.
func (l Link) Ambiguous() bool { return len(l.SenderCandidates) > 1 || len(l.ReceiverCandidates) > 1 }

package neighbors_test

import (
	"strings"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestKindSaysWhichMeasurementsDescribeTheLink(t *testing.T) {
	cases := []struct {
		kind        neighbors.Kind
		snr, rssi   bool
		senderHop   bool
		receiverHop bool
	}{
		{neighbors.ZeroHop, true, true, false, false},
		{neighbors.FirstHop, false, false, false, true},
		{neighbors.MidHop, false, false, true, true},
		{neighbors.LastHop, true, true, true, false},
		{neighbors.TraceHop, true, false, true, true},
	}
	if len(cases) != len(neighbors.Kinds) {
		t.Fatalf("%d cases for %d kinds", len(cases), len(neighbors.Kinds))
	}
	for _, c := range cases {
		if got := c.kind.CarriesSNR(); got != c.snr {
			t.Errorf("%s CarriesSNR = %v, want %v", c.kind, got, c.snr)
		}
		if got := c.kind.CarriesRSSI(); got != c.rssi {
			t.Errorf("%s CarriesRSSI = %v, want %v", c.kind, got, c.rssi)
		}
		if got := c.kind.SenderIsPrefix(); got != c.senderHop {
			t.Errorf("%s SenderIsPrefix = %v, want %v", c.kind, got, c.senderHop)
		}
		if got := c.kind.ReceiverIsPrefix(); got != c.receiverHop {
			t.Errorf("%s ReceiverIsPrefix = %v, want %v", c.kind, got, c.receiverHop)
		}
	}
}

func TestParseKindReadsEveryKindAndNothingElse(t *testing.T) {
	for _, kind := range neighbors.Kinds {
		if got, ok := neighbors.ParseKind(string(kind)); !ok || got != kind {
			t.Errorf("ParseKind(%q) = %v, %v", kind, got, ok)
		}
	}
	if _, ok := neighbors.ParseKind("sideways"); ok {
		t.Error("ParseKind accepted an unknown kind")
	}
}

func TestSignalMeanIsZeroWithoutAMeasurement(t *testing.T) {
	if got := (neighbors.Signal{}).Mean(); got != 0 {
		t.Errorf("empty Mean = %v, want 0", got)
	}
	if got := (neighbors.Signal{Count: 4, Sum: 10, Min: 1, Max: 4}).Mean(); got != 2.5 {
		t.Errorf("Mean = %v, want 2.5", got)
	}
}

func TestLinkReportsWhetherBothEndsAreKnown(t *testing.T) {
	resolved := neighbors.Link{Sender: "aa", Receiver: "bb"}
	open := neighbors.Link{Receiver: "bb", SenderCandidates: []string{"c1", "c2"}}
	openReceiver := neighbors.Link{Sender: "bb", ReceiverCandidates: []string{"c1", "c2"}}
	none := neighbors.Link{Receiver: "bb"}
	if !resolved.Resolved() || resolved.Ambiguous() {
		t.Errorf("resolved link: Resolved=%v Ambiguous=%v", resolved.Resolved(), resolved.Ambiguous())
	}
	if open.Resolved() || !open.Ambiguous() {
		t.Errorf("open link with candidates: Resolved=%v Ambiguous=%v", open.Resolved(), open.Ambiguous())
	}
	if openReceiver.Resolved() || !openReceiver.Ambiguous() {
		t.Errorf("open receiver with candidates: Resolved=%v Ambiguous=%v", openReceiver.Resolved(), openReceiver.Ambiguous())
	}
	if none.Resolved() || none.Ambiguous() {
		t.Errorf("open link with no candidates: Resolved=%v Ambiguous=%v", none.Resolved(), none.Ambiguous())
	}
}

func TestNeedsOriginatorKeyOnlyForPayloadsWithAFullSenderKey(t *testing.T) {
	cases := []struct {
		kind    neighbors.Kind
		payload types.PayloadType
		want    bool
	}{
		{neighbors.ZeroHop, types.PayloadADVERT, true},
		{neighbors.FirstHop, types.PayloadANON_REQ, true},
		{neighbors.FirstHop, types.PayloadTXT_MSG, false},
		{neighbors.LastHop, types.PayloadADVERT, false},
	}
	for _, c := range cases {
		if got := c.kind.NeedsOriginatorKey(c.payload); got != c.want {
			t.Errorf("%s/%v = %v, want %v", c.kind, c.payload, got, c.want)
		}
	}
}

func TestResolveSetsAsideTheKnownEnd(t *testing.T) {
	r1 := "aa11" + strings.Repeat("0", 60)
	r2 := "bb22" + strings.Repeat("0", 60)
	r3 := "bb33" + strings.Repeat("0", 60)
	p := neighbors.NewPrefixes([]string{r1, r2, r3}, 8)

	cases := []struct {
		name  string
		hop   string
		known string
		want  neighbors.Resolution
	}{
		{"one node starts with it", "aa", "ee", neighbors.Resolution{Outcome: neighbors.Resolved, Node: r1}},
		{"upper case hop", "AA", "ee", neighbors.Resolution{Outcome: neighbors.Resolved, Node: r1}},
		{"two nodes start with it", "bb", "ee", neighbors.Resolution{Outcome: neighbors.Ambiguous}},
		{"longer prefix separates them", "bb22", "ee", neighbors.Resolution{Outcome: neighbors.Resolved, Node: r2}},
		{"known end is the only match", "aa", r1, neighbors.Resolution{Outcome: neighbors.OnlyKnown}},
		{"known end shares the prefix with one other", "bb", r2, neighbors.Resolution{Outcome: neighbors.Resolved, Node: r3}},
		{"nobody starts with it", "dd", "ee", neighbors.Resolution{Outcome: neighbors.Unknown}},
		{"full key", r3, "ee", neighbors.Resolution{Outcome: neighbors.Resolved, Node: r3}},
		{"ten characters is beyond the limit", r1[:10], "ee", neighbors.Resolution{Outcome: neighbors.Unknown}},
	}
	for _, c := range cases {
		if got := p.Resolve(c.hop, c.known); got != c.want {
			t.Errorf("%s: Resolve(%q, %.4s) = %+v, want %+v", c.name, c.hop, c.known, got, c.want)
		}
	}
}

func TestStrictHonoursTheTrustThreshold(t *testing.T) {
	r1 := "aa11" + strings.Repeat("0", 60)
	r2 := "bb22" + strings.Repeat("0", 60)
	r3 := "bb33" + strings.Repeat("0", 60)
	p := neighbors.NewPrefixes([]string{r1, r2, r3}, 16)
	all := &packetpath.TrustConfig{MinHashBytesForMapping: 1}
	twoBytes := &packetpath.TrustConfig{MinHashBytesForMapping: 2}

	if got, ok := p.Strict("aa", all); !ok || got != r1 {
		t.Errorf("trust-all Strict(aa) = %q, %v", got, ok)
	}
	if _, ok := p.Strict("aa", twoBytes); ok {
		t.Error("a one-byte hop passed a two-byte threshold")
	}
	if got, ok := p.Strict("aa11", twoBytes); !ok || got != r1 {
		t.Errorf("two-byte Strict(aa11) = %q, %v", got, ok)
	}
	if _, ok := p.Strict("bb", all); ok {
		t.Error("an ambiguous hop resolved")
	}
	if got, ok := p.Strict(r2[:12], all); !ok || got != r2 {
		t.Errorf("twelve-character Strict = %q, %v", got, ok)
	}
}

func TestPrefixesListMatchesAndEveryIndexedPrefix(t *testing.T) {
	a := "aabbccdd" + strings.Repeat("0", 56)
	b := "AABB11" + strings.Repeat("0", 58)
	p := neighbors.NewPrefixes([]string{b, a, a}, 8)
	if got := p.Matches("aabb"); len(got) != 2 || got[0] != a && got[0] != strings.ToLower(b) {
		t.Errorf("Matches(aabb) = %v", got)
	}
	if got := p.Matches("AABBCC"); len(got) != 1 || got[0] != a {
		t.Errorf("Matches(AABBCC) = %v, want the one key, once", got)
	}
	if got := p.Matches("aabbccdd00"); len(got) != 0 {
		t.Errorf("a prefix beyond the limit matched %v", got)
	}
	if got := p.Matches(a); len(got) != 1 {
		t.Errorf("the full key did not match: %v", got)
	}
	all := p.All(6)
	for _, prefix := range all {
		if len(prefix) < 6 {
			t.Errorf("All(6) returned %q", prefix)
		}
	}
	if len(all) != 6 || all[0] != "aabb11" {
		t.Errorf("All(6) = %v", all)
	}
}

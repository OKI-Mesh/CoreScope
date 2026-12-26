package types

import "testing"

func TestParseRawFrameAcceptsEitherCaseAndFormatsUppercase(t *testing.T) {
	for _, in := range []string{"0a01ff", "0A01FF", "0a01FF"} {
		f, err := ParseRawFrame(in)
		if err != nil {
			t.Fatalf("ParseRawFrame(%q): %v", in, err)
		}
		if got := f.Hex(); got != "0A01FF" {
			t.Errorf("ParseRawFrame(%q).Hex() = %q, want 0A01FF", in, got)
		}
	}
}

func TestParseRawFrameRejectsInvalidHex(t *testing.T) {
	for _, in := range []string{"abc", "zz", "FRAME2HOPS"} {
		if _, err := ParseRawFrame(in); err == nil {
			t.Errorf("ParseRawFrame(%q) succeeded, want an error", in)
		}
	}
}

func TestParseRawFrameEmptyIsNonNil(t *testing.T) {
	f, err := ParseRawFrame("")
	if err != nil {
		t.Fatal(err)
	}
	if f == nil || len(f) != 0 {
		t.Errorf("ParseRawFrame(\"\") = %#v, want an empty non-nil frame", f)
	}
}

func TestRawFrameHashSize(t *testing.T) {
	for _, c := range []struct {
		name  string
		hex   string
		route RouteType
		want  int
		ok    bool
	}{
		{"flood one byte", "1100AA", RouteFlood, 1, true},
		{"flood two bytes", "1140AA", RouteFlood, 2, true},
		{"flood three bytes", "1180AA", RouteFlood, 3, true},
		{"flood reserved four", "11C0AA", RouteFlood, 0, false},
		{"direct reads offset one", "1240AA", RouteDirect, 2, true},
		{"transport flood reads offset five", "08AABBCCDD80EE", RouteTransportFlood, 3, true},
		{"transport direct reads offset five", "0CAABBCCDD40EE", RouteTransportDirect, 2, true},
		{"transport frame too short", "08AABBCCDD", RouteTransportFlood, 0, false},
		{"flood frame too short", "11", RouteFlood, 0, false},
		{"empty frame", "", RouteFlood, 0, false},
		{"unknown route", "1140AA", RouteUnknown, 0, false},
	} {
		frame, err := ParseRawFrame(c.hex)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got, ok := frame.HashSize(c.route); got != c.want || ok != c.ok {
			t.Errorf("%s: HashSize = (%d, %v), want (%d, %v)", c.name, got, ok, c.want, c.ok)
		}
	}
}

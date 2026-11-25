package types

import "testing"

func TestNewIATA(t *testing.T) {
	cases := []struct {
		raw  string
		want IATA
	}{
		{"CVG", "CVG"},
		{"cvg", "CVG"},
		{"  cvg\t", "CVG"},
		{"Cvg", "CVG"},
		{"", ""},
		{"   ", ""},
	}
	for _, c := range cases {
		if got := NewIATA(c.raw); got != c.want {
			t.Errorf("NewIATA(%q) = %q, want %q", c.raw, got, c.want)
		}
	}
}

func TestIATA_IsValid(t *testing.T) {
	cases := []struct {
		code IATA
		want bool
	}{
		{"CVG", true},
		{"", false},
		{"CV", false},
		{"CVGX", false},
		{"MGY BOR", false},
		{"REPEATER", false},
		{"cvg", false},
		{"C1G", false},
		{"<CV", false},
		{"ÉÉA", false},
	}
	for _, c := range cases {
		if got := c.code.IsValid(); got != c.want {
			t.Errorf("IATA(%q).IsValid() = %v, want %v", string(c.code), got, c.want)
		}
	}
}

func TestIATA_IsZero(t *testing.T) {
	if !NewIATA(" ").IsZero() {
		t.Error("blank code should be zero")
	}
	if NewIATA("cvg").IsZero() {
		t.Error("CVG should not be zero")
	}
}

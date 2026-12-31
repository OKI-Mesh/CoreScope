package main

import (
	"strings"
	"testing"
	"time"
)

func TestParseCutoff(t *testing.T) {
	cutoff, err := ParseCutoff("2026-03-02T00:00:00Z")
	if err != nil {
		t.Fatalf("ParseCutoff: %v", err)
	}
	if !cutoff.IsSet() {
		t.Fatal("IsSet() = false, want true")
	}
	if want := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC); !cutoff.Boundary().Equal(want) {
		t.Errorf("Boundary() = %v, want %v", cutoff.Boundary(), want)
	}

	offset, err := ParseCutoff("2026-03-02T02:00:00+02:00")
	if err != nil {
		t.Fatalf("a midnight written with an offset: %v", err)
	}
	if !offset.Boundary().Equal(cutoff.Boundary()) {
		t.Errorf("offset cutoff = %v, want %v", offset.Boundary(), cutoff.Boundary())
	}

	none, err := ParseCutoff("")
	if err != nil || none.IsSet() {
		t.Errorf("ParseCutoff(\"\") = (%v, %v), want an unset cutoff", none, err)
	}
}

func TestParseCutoffRefuses(t *testing.T) {
	for _, value := range []string{"2026-03-02T00:00:01Z", "2026-03-02T00:30:00Z", "2026-03-02", "yesterday", "2026-03-02T00:30:00+02:00", "2026-03-02T12:00:00Z"} {
		if _, err := ParseCutoff(value); err == nil {
			t.Errorf("ParseCutoff(%q) accepted a value that is not a UTC midnight", value)
		}
	}
	if _, err := ParseCutoff("2026-03-02T12:00:00Z"); err == nil || !strings.Contains(err.Error(), "2026-03-02T00:00:00Z") {
		t.Errorf("error = %v, want one that suggests the midnight", err)
	}
}

func TestCutoffKeeps(t *testing.T) {
	cutoff, err := ParseCutoff("2026-03-02T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
	if !cutoff.Keeps(at) {
		t.Error("a transmission exactly at the cutoff is cut, want kept")
	}
	if cutoff.Keeps(at.Add(-time.Microsecond)) {
		t.Error("a transmission a microsecond before the cutoff is kept, want cut")
	}
	if !(Cutoff{}).Keeps(time.Time{}) {
		t.Error("an unset cutoff cut a transmission")
	}
}

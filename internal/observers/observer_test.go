package observers

import (
	"testing"
	"time"
)

func TestRelayReportIsNilUntilTheObserverHasReported(t *testing.T) {
	if got := (Observer{CanRelay: true, CanRelaySeen: false}).RelayReport(); got != nil {
		t.Errorf("never reported: %v, want nil even though can_relay defaults to true", *got)
	}
	if got := (Observer{CanRelay: true, CanRelaySeen: true}).RelayReport(); got == nil || !*got {
		t.Errorf("repeat:on: %v, want true", got)
	}
	if got := (Observer{CanRelay: false, CanRelaySeen: true}).RelayReport(); got == nil || *got {
		t.Errorf("repeat:off: %v, want false", got)
	}
}

func TestNaiveClockDecaysAfterTheWindow(t *testing.T) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	skew := int64(-3600)
	at := func(ago time.Duration) *time.Time { t := now.Add(-ago); return &t }

	t.Run("no event recorded", func(t *testing.T) {
		if got := (Observer{}).NaiveClock(now); got.Active {
			t.Errorf("active = true with no event")
		}
	})
	t.Run("an event inside the window", func(t *testing.T) {
		o := Observer{ClockSkewSeconds: &skew, ClockSkewCount24h: 3, ClockLastNaiveAt: at(time.Hour)}
		got := o.NaiveClock(now)
		if !got.Active || got.SkewSeconds == nil || *got.SkewSeconds != -3600 || got.Count24h != 3 || got.LastAt != o.ClockLastNaiveAt {
			t.Errorf("NaiveClock = %+v, want the stored event", got)
		}
	})
	t.Run("an event exactly at the window edge still counts", func(t *testing.T) {
		o := Observer{ClockSkewSeconds: &skew, ClockSkewCount24h: 1, ClockLastNaiveAt: at(NaiveClockWindow)}
		if !o.NaiveClock(now).Active {
			t.Error("active = false at exactly 24h")
		}
	})
	t.Run("an event past the window has decayed", func(t *testing.T) {
		o := Observer{ClockSkewSeconds: &skew, ClockSkewCount24h: 3, ClockLastNaiveAt: at(NaiveClockWindow + time.Second)}
		if got := o.NaiveClock(now); got != (NaiveClock{}) {
			t.Errorf("NaiveClock = %+v, want the zero value once decayed", got)
		}
	})
}

func TestNewRetentionReadsTheConfiguredWindows(t *testing.T) {
	for _, c := range []struct {
		name         string
		observerDays int
		purgeDays    int
		want         Retention
	}{
		{"unset gives the default hide window and no purge", 0, 0, Retention{StaleDays: DefaultStaleDays}},
		{"a window", 30, 90, Retention{StaleDays: 30, PurgeDays: 90}},
		{"-1 keeps silent observers forever", -1, 0, Retention{}},
		{"anything below -1 is the same", -7, 0, Retention{}},
		{"a negative purge is off", 14, -1, Retention{StaleDays: 14}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := NewRetention(c.observerDays, c.purgeDays); got != c.want {
				t.Errorf("NewRetention(%d, %d) = %+v, want %+v", c.observerDays, c.purgeDays, got, c.want)
			}
		})
	}
}

func TestRetentionCutoffs(t *testing.T) {
	now := time.Date(2026, 3, 15, 12, 0, 0, 0, time.UTC)

	for _, c := range []struct {
		name      string
		days      int
		want      time.Time
		wantFound bool
	}{
		{"a window", 30, now.AddDate(0, 0, -30), true},
		{"zero keeps every observer", 0, time.Time{}, false},
		{"negative keeps every observer", -1, time.Time{}, false},
	} {
		t.Run("stale "+c.name, func(t *testing.T) {
			got, ok := Retention{StaleDays: c.days}.StaleCutoff(now)
			if ok != c.wantFound || !got.Equal(c.want) {
				t.Errorf("StaleCutoff = %s, %v; want %s, %v", got, ok, c.want, c.wantFound)
			}
		})
	}

	for _, c := range []struct {
		name      string
		days      int
		want      time.Time
		wantFound bool
	}{
		{"a window", 90, now.AddDate(0, 0, -90), true},
		{"zero is off", 0, time.Time{}, false},
		{"negative is off", -1, time.Time{}, false},
	} {
		t.Run("purge "+c.name, func(t *testing.T) {
			got, ok := Retention{PurgeDays: c.days}.PurgeCutoff(now)
			if ok != c.wantFound || !got.Equal(c.want) {
				t.Errorf("PurgeCutoff = %s, %v; want %s, %v", got, ok, c.want, c.wantFound)
			}
		})
	}
}

// Issue #770: the region filter dropdown's "All" option was being sent to the
// backend as ?region=All. The backend then tried to match observers with IATA
// code "ALL", which never exists, producing an empty channel/packet list.
//
// "All" / "ALL" / "all" / "" must all be treated as "no region filter".
func TestRegionCodesAllIsNoFilter(t *testing.T) {
	for _, tc := range []struct{ name, in string }{
		{"empty", ""},
		{"literal All (frontend dropdown label)", "All"},
		{"upper ALL", "ALL"},
		{"lower all", "all"},
		{"All with whitespace", "  All  "},
		{"All in csv with empty siblings", "All,"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := RegionCodes(tc.in); got != nil {
				t.Errorf("RegionCodes(%q) = %v, want nil (no filter)", tc.in, got)
			}
		})
	}
}

// Real region codes must still pass through unchanged (case-folded to upper).
func TestRegionCodesRealCodesArePreserved(t *testing.T) {
	got := RegionCodes("sjc,PDX")
	if len(got) != 2 || got[0] != "SJC" || got[1] != "PDX" {
		t.Errorf("RegionCodes(\"sjc,PDX\") = %v, want [SJC PDX]", got)
	}
	if got := RegionCodes("sjc,All,pdx"); len(got) != 2 {
		t.Errorf("RegionCodes with All among codes = %v, want the two codes", got)
	}
}

package neighbors

import (
	"testing"
	"time"
)

func TestSettingsDefaultsApplyToNilAndUnsetValues(t *testing.T) {
	for name, s := range map[string]*Settings{"nil": nil, "unset": {}} {
		if got := s.Days(); got != DefaultMaxAgeDays {
			t.Errorf("%s: Days() = %d, want %d", name, got, DefaultMaxAgeDays)
		}
		if got := s.EdgeKm(); got != DefaultMaxEdgeKm {
			t.Errorf("%s: EdgeKm() = %v, want %v", name, got, DefaultMaxEdgeKm)
		}
	}
}

func TestSettingsConfiguredValuesWin(t *testing.T) {
	s := &Settings{MaxAgeDays: 3, MaxEdgeKm: 40}
	if got := s.Days(); got != 3 {
		t.Errorf("Days() = %d, want 3", got)
	}
	if got := s.EdgeKm(); got != 40 {
		t.Errorf("EdgeKm() = %v, want 40", got)
	}
	if got := (&Settings{MaxEdgeKm: -1}).EdgeKm(); got != 0 {
		t.Errorf("a negative MaxEdgeKm turns the filter off: EdgeKm() = %v, want 0", got)
	}
}

func TestSettingsWindowEndsWithTodayAndCoversTheConfiguredDays(t *testing.T) {
	now := time.Date(2026, 3, 10, 15, 30, 0, 0, time.UTC)
	from, to := (&Settings{MaxAgeDays: 3}).Window(now)
	if want := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC); !from.Equal(want) {
		t.Errorf("from = %s, want %s", from, want)
	}
	if want := time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC); !to.Equal(want) {
		t.Errorf("to = %s, want %s", to, want)
	}
	from, to = (*Settings)(nil).Window(now)
	if want := time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC); !from.Equal(want) || !to.Equal(time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("default window = [%s, %s), want [%s, 2026-03-11)", from, to, want)
	}
}

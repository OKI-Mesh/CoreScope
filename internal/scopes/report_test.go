package scopes

import (
	"strings"
	"testing"
	"time"
)

func TestReportedAtIsTooFarAheadOnlyPastTheAllowance(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		at   time.Time
		want bool
	}{
		{"an hour in the past", now.Add(-time.Hour), false},
		{"now", now, false},
		{"ordinary clock skew", now.Add(2 * time.Minute), false},
		{"exactly the allowance", now.Add(MaxReportAhead), false},
		{"a second past the allowance", now.Add(MaxReportAhead + time.Second), true},
		{"years ahead", now.AddDate(5, 0, 0), true},
		{"ahead in another zone, still the same instant as now", now.In(time.FixedZone("", 5*3600)), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ReportedAt(c.at).IsTooFarAhead(now); got != c.want {
				t.Errorf("ReportedAt(%v).IsTooFarAhead(%v) = %v, want %v", c.at, now, got, c.want)
			}
		})
	}
}

func TestConfiguredListIsTooLongCountsTheStoredForm(t *testing.T) {
	// 51 five-byte names joined by 50 commas is 305 bytes; 36 names is 215.
	name := "#abcd"
	cases := []struct {
		name string
		list ConfiguredList
		want bool
	}{
		{"empty", ConfiguredList{}, false},
		{"nil", nil, false},
		{"a few regions", ConfiguredList{"#be", "#nl", "*"}, false},
		{"36 names", ConfiguredList(strings.Fields(strings.TrimSpace(strings.Repeat(name+" ", 36)))), false},
		{"one name of exactly the cap", ConfiguredList{"#" + strings.Repeat("a", MaxConfiguredLen-1)}, false},
		{"one name a byte over the cap", ConfiguredList{"#" + strings.Repeat("a", MaxConfiguredLen)}, true},
		{"51 names", ConfiguredList(strings.Fields(strings.TrimSpace(strings.Repeat(name+" ", 51)))), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.list.IsTooLong(); got != c.want {
				t.Errorf("IsTooLong() = %v (len %d), want %v", got, len(c.list.String()), c.want)
			}
		})
	}
}

package config

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestDurationReadsStrings(t *testing.T) {
	var j Jobs
	if err := json.Unmarshal([]byte(`{"rollupInterval":"2h","neighborInterval":"90s"}`), &j); err != nil {
		t.Fatal(err)
	}
	s := j.Schedule()
	if s.Rollup != 2*time.Hour || s.Neighbors != 90*time.Second || s.NodeRegions != time.Minute {
		t.Fatalf("schedule = %+v", s)
	}
}

func TestScopeAuditIntervalsDefaultAndOverride(t *testing.T) {
	var none *Jobs
	if s := none.Schedule(); s.ScopeAudit != 5*time.Minute || s.ScopeAuditWeek != time.Hour {
		t.Fatalf("defaults = %+v, want 5m and 1h", s)
	}
	var j Jobs
	if err := json.Unmarshal([]byte(`{"scopeAuditInterval":"2m","scopeAuditWeekInterval":"30m"}`), &j); err != nil {
		t.Fatal(err)
	}
	if s := j.Schedule(); s.ScopeAudit != 2*time.Minute || s.ScopeAuditWeek != 30*time.Minute {
		t.Fatalf("schedule = %+v, want 2m and 30m", s)
	}
	j.ScopeAuditInterval = -1
	if err := j.Validate(); err == nil {
		t.Fatal("a negative scope audit interval was accepted")
	}
}

func TestRetentionIntervalDefaultsToADayAndOverrides(t *testing.T) {
	var none *Jobs
	if s := none.Schedule(); s.Retention != 24*time.Hour {
		t.Fatalf("default = %s, want 24h", s.Retention)
	}
	var j Jobs
	if err := json.Unmarshal([]byte(`{"retentionInterval":"6h"}`), &j); err != nil {
		t.Fatal(err)
	}
	if s := j.Schedule(); s.Retention != 6*time.Hour {
		t.Fatalf("schedule = %+v, want 6h", s)
	}
	j.RetentionInterval = -1
	if err := j.Validate(); err == nil {
		t.Fatal("a negative retention interval was accepted")
	}
}

func TestDurationRejectsBareNumbers(t *testing.T) {
	var j Jobs
	err := json.Unmarshal([]byte(`{"rollupInterval":3600}`), &j)
	if err == nil || !strings.Contains(err.Error(), "must be a string") {
		t.Fatalf("err = %v", err)
	}
}

func TestNegativeIntervalIsRejected(t *testing.T) {
	if _, _, err := Parse([]byte(`{"jobs":{"neighborInterval":"-5m"}}`)); err == nil {
		t.Fatal("expected error")
	}
}

func TestNilJobsUsesDefaults(t *testing.T) {
	var j *Jobs
	if s := j.Schedule(); s.Neighbors != 15*time.Minute {
		t.Fatalf("schedule = %+v", s)
	}
}

func TestParseWarnsOnUnknownKeys(t *testing.T) {
	_, warns, err := Parse([]byte(`{"_comment":"x","retention":{"packetDays":7,"packetDay":3,"_note":"y"},"jobs":{"rollupIntervall":"1h"},"bogus":1,"port":3000}`))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`"retention.packetDay"`, `"jobs.rollupIntervall"`, `"bogus"`}
	if len(warns) != len(want) {
		t.Fatalf("warnings = %v", warns)
	}
	for _, w := range want {
		found := false
		for _, got := range warns {
			found = found || strings.Contains(got, w)
		}
		if !found {
			t.Errorf("missing warning for %s in %v", w, warns)
		}
	}
}

func TestExampleConfigParsesWithoutWarnings(t *testing.T) {
	data, err := os.ReadFile("../../config.example.json")
	if err != nil {
		t.Skip("no config.example.json in this tree")
	}
	_, warns, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(warns) != 0 {
		t.Fatalf("warnings: %v", warns)
	}
}

func TestLoadMissingFileWarns(t *testing.T) {
	cfg, warns, err := Load(t.TempDir() + "/none.json")
	if err != nil || cfg == nil || len(warns) != 1 {
		t.Fatalf("cfg=%v warns=%v err=%v", cfg, warns, err)
	}
}

func TestLoadMalformedJSONFails(t *testing.T) {
	path := t.TempDir() + "/config.json"
	if err := os.WriteFile(path, []byte(`{"analytics": `), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Load(path); err == nil {
		t.Fatal("malformed config was accepted")
	}
}

func TestLoadUnreadablePathFails(t *testing.T) {
	if _, _, err := Load(t.TempDir()); err == nil {
		t.Fatal("a directory was read as a config file")
	}
}

func TestLegacySecondsStillWorkAndWarn(t *testing.T) {
	cfg, warns, err := Parse([]byte(`{"jobs":{"neighborIntervalSec":300,"rollupInterval":"2h","rollupIntervalSec":60}}`))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Jobs.Schedule()
	if s.Neighbors != 5*time.Minute || s.Rollup != 2*time.Hour {
		t.Fatalf("schedule = %+v", s)
	}
	if len(warns) != 2 {
		t.Fatalf("warnings = %v", warns)
	}
}

func TestForeignBufferKm(t *testing.T) {
	cfg, _, err := Parse([]byte(`{"geo_filter":{"bufferKm":25}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.ForeignBufferKm(); got != 25 {
		t.Fatalf("buffer = %v", got)
	}
	empty, _, _ := Parse([]byte(`{}`))
	if empty.ForeignBufferKm() != 0 {
		t.Fatal("no geo_filter must give zero")
	}
}

func TestSharedSectionsAgreeAcrossServices(t *testing.T) {
	_, warns, err := Parse([]byte(`{"retention":{"observerDays":7,"packetDays":7,"metricsDays":7},"runtime":{"maxMemoryMB":512},"clientRxCoverage":{"enabled":true}}`))
	if err != nil || len(warns) != 0 {
		t.Fatalf("warns=%v err=%v", warns, err)
	}
}

func TestInternalAPIEnvironmentWinsOverTheFile(t *testing.T) {
	cfg, _, err := Parse([]byte(`{"internalApi":{"listen":":1","url":"http://file:1","token":"file"}}`))
	if err != nil {
		t.Fatal(err)
	}
	a := cfg.InternalAPI
	if a.ListenValue() != ":1" || a.URLValue() != "http://file:1" || a.TokenValue() != "file" {
		t.Fatalf("file values: %q %q %q", a.ListenValue(), a.URLValue(), a.TokenValue())
	}
	t.Setenv("INTERNAL_API_LISTEN", ":2")
	t.Setenv("INTERNAL_API_URL", "http://env:2")
	t.Setenv("INTERNAL_API_TOKEN", "env")
	if a.ListenValue() != ":2" || a.URLValue() != "http://env:2" || a.TokenValue() != "env" {
		t.Fatalf("env values: %q %q %q", a.ListenValue(), a.URLValue(), a.TokenValue())
	}
	var none *InternalAPI
	if none.URLValue() != "http://env:2" {
		t.Fatal("a nil block must still read the environment")
	}
}

func TestNodesActiveWindow(t *testing.T) {
	for _, c := range []struct {
		name   string
		config string
		want   time.Duration
	}{
		{"no nodes block", `{}`, 141 * time.Hour},
		{"block without the key", `{"nodes":{}}`, 141 * time.Hour},
		{"zero is the default", `{"nodes":{"activeWindowHours":0}}`, 141 * time.Hour},
		{"one hour is the minimum", `{"nodes":{"activeWindowHours":1}}`, time.Hour},
		{"twelve hours", `{"nodes":{"activeWindowHours":12}}`, 12 * time.Hour},
	} {
		cfg, warnings, err := Parse([]byte(c.config))
		if err != nil || len(warnings) != 0 {
			t.Fatalf("%s: warnings=%v err=%v", c.name, warnings, err)
		}
		if got := cfg.Nodes.ActiveWindow(); got != c.want {
			t.Errorf("%s: active window = %s, want %s", c.name, got, c.want)
		}
	}
}

func TestNodesActiveWindowRejectsANegativeValue(t *testing.T) {
	if _, _, err := Parse([]byte(`{"nodes":{"activeWindowHours":-5}}`)); err == nil {
		t.Fatal("a negative activeWindowHours was accepted")
	}
}

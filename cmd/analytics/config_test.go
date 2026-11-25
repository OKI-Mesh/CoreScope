package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestScheduleDefaults(t *testing.T) {
	want := Schedule{Rollup: time.Hour, Neighbors: 15 * time.Minute, NodeRegions: time.Minute}
	for name, cfg := range map[string]*Config{
		"nil config":        nil,
		"no jobs block":     {},
		"empty jobs block":  {Jobs: &JobsConfig{}},
		"negative interval": {Jobs: &JobsConfig{RollupIntervalSec: -5, NeighborIntervalSec: -1, NodeRegionsIntervalSec: -60}},
	} {
		if got := cfg.Schedule(); got != want {
			t.Errorf("%s: schedule = %+v, want %+v", name, got, want)
		}
	}
}

func TestLoadConfigReadsTheJobsBlockAndIgnoresTheRest(t *testing.T) {
	path := writeConfig(t, `{
		"mqttSources": [{"name": "x", "broker": "tcp://localhost:1883", "topics": ["meshcore/#"]}],
		"db": {"connectionString": "postgres://u:p@h/db"},
		"geo_filter": {"bufferKm": 25},
		"analytics": {"defaultIntervalSeconds": 300},
		"jobs": {"rollupIntervalSec": 1800, "neighborIntervalSec": 300, "nodeRegionsIntervalSec": 30}
	}`)
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.DB.DSN(); got != "postgres://u:p@h/db" {
		t.Errorf("DSN = %q", got)
	}
	if got := cfg.ForeignBufferKm(); got != 25 {
		t.Errorf("ForeignBufferKm = %v, want 25", got)
	}
	want := Schedule{Rollup: 30 * time.Minute, Neighbors: 5 * time.Minute, NodeRegions: 30 * time.Second}
	if got := cfg.Schedule(); got != want {
		t.Errorf("schedule = %+v, want %+v", got, want)
	}
}

func TestLoadConfigWithoutAGeoFilterHasNoBuffer(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, `{}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.ForeignBufferKm(); got != 0 {
		t.Errorf("ForeignBufferKm = %v, want 0", got)
	}
}

func TestLoadConfigMissingFileGivesDefaults(t *testing.T) {
	cfg, err := LoadConfig(filepath.Join(t.TempDir(), "absent.json"))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Schedule().Neighbors; got != 15*time.Minute {
		t.Errorf("neighbor interval = %s, want 15m", got)
	}
}

func TestLoadConfigMalformedJSONFails(t *testing.T) {
	if _, err := LoadConfig(writeConfig(t, `{"analytics": `)); err == nil {
		t.Fatal("malformed config was accepted")
	}
}

func TestLoadConfigUnreadablePathFails(t *testing.T) {
	if _, err := LoadConfig(t.TempDir()); err == nil {
		t.Fatal("a directory was read as a config file")
	}
}

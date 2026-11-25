package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/dbconfig"
	"github.com/OKI-Mesh/CoreScope/internal/geofilter"
)

const (
	defaultRollupInterval      = time.Hour
	defaultNeighborInterval    = 15 * time.Minute
	defaultNodeRegionsInterval = time.Minute
)

// Config is the part of config.json the analytics service reads. The file is
// shared with the ingestor and the server, which read other parts of it.
type Config struct {
	DB        *dbconfig.DBConfig `json:"db,omitempty"`
	GeoFilter *geofilter.Config  `json:"geo_filter,omitempty"`
	Jobs      *JobsConfig        `json:"jobs,omitempty"`
}

// JobsConfig is the "jobs" block of config.json. Intervals are in
// seconds; zero or negative values mean the default.
type JobsConfig struct {
	// RollupIntervalSec is how often the whole rollup window is rebuilt.
	RollupIntervalSec int `json:"rollupIntervalSec,omitempty"`
	// NeighborIntervalSec is how often today's neighbor edges are rebuilt.
	NeighborIntervalSec int `json:"neighborIntervalSec,omitempty"`
	// NodeRegionsIntervalSec is how often node_regions is refreshed from the
	// latest adverts.
	NodeRegionsIntervalSec int `json:"nodeRegionsIntervalSec,omitempty"`
}

// Schedule is how often each job runs.
type Schedule struct {
	Rollup      time.Duration
	Neighbors   time.Duration
	NodeRegions time.Duration
}

// LoadConfig reads the config file. A missing file gives the defaults, as the
// ingestor does, so the service can start from environment variables alone.
func LoadConfig(path string) (*Config, error) {
	var cfg Config
	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("reading config %s: %w", path, err)
		}
		log.Printf("config file %s not found, using defaults", path)
		return &cfg, nil
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config %s: %w", path, err)
	}
	return &cfg, nil
}

// Schedule returns the configured intervals, with the default for any that is
// missing or not positive.
func (c *Config) Schedule() Schedule {
	s := Schedule{Rollup: defaultRollupInterval, Neighbors: defaultNeighborInterval, NodeRegions: defaultNodeRegionsInterval}
	if c == nil || c.Jobs == nil {
		return s
	}
	if c.Jobs.RollupIntervalSec > 0 {
		s.Rollup = time.Duration(c.Jobs.RollupIntervalSec) * time.Second
	}
	if c.Jobs.NeighborIntervalSec > 0 {
		s.Neighbors = time.Duration(c.Jobs.NeighborIntervalSec) * time.Second
	}
	if c.Jobs.NodeRegionsIntervalSec > 0 {
		s.NodeRegions = time.Duration(c.Jobs.NodeRegionsIntervalSec) * time.Second
	}
	return s
}

// ForeignBufferKm is the geofilter's bufferKm, or zero when no geofilter is
// configured: the buffer inside which a node is not counted as foreign.
func (c *Config) ForeignBufferKm() float64 {
	if c == nil || c.GeoFilter == nil {
		return 0
	}
	return c.GeoFilter.BufferKm
}

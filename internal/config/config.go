// Package config is the typed form of config.json, the one file the ingestor,
// the server and the analytics service all read. Each service reads the
// sections it uses; a section that more than one service reads is defined
// here, once, so the services cannot drift apart on its keys.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/dbconfig"
	"github.com/OKI-Mesh/CoreScope/internal/geofilter"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

// Config holds the sections of config.json that more than one service reads.
type Config struct {
	DB                *dbconfig.DBConfig      `json:"db,omitempty"`
	GeoFilter         *geofilter.Config       `json:"geo_filter,omitempty"`
	PathTrust         *packetpath.TrustConfig `json:"pathTrust,omitempty"`
	NeighborGraph     *neighbors.Settings     `json:"neighborGraph,omitempty"`
	Retention         *Retention              `json:"retention,omitempty"`
	Nodes             *Nodes                  `json:"nodes,omitempty"`
	Runtime           *Runtime                `json:"runtime,omitempty"`
	ClientRxCoverage  *ClientRxCoverage       `json:"clientRxCoverage,omitempty"`
	ObserverBlacklist []string                `json:"observerBlacklist,omitempty"`
	// Deprecated: the prune file queue is gone; the server calls the analytics
	// internal API instead. Parse warns when it is set.
	PruneQueuePath string       `json:"pruneQueuePath,omitempty"`
	Jobs           *Jobs        `json:"jobs,omitempty"`
	InternalAPI    *InternalAPI `json:"internalApi,omitempty"`
	Telemetry      *Telemetry   `json:"telemetry,omitempty"`
	IngestorAPI    *IngestorAPI `json:"ingestorApi,omitempty"`
}

// OtherTopLevelKeys are the top-level keys that exist in config.json but are
// read by one service only, and so are defined in that service. Together with
// the keys of Config they are every key a service may find in the file; each
// service tests that its own keys are in this list.
var OtherTopLevelKeys = []string{
	"analytics", "apiKey", "areas", "autoRegionKeys", "batteryThresholds", "branding", "cacheInvalidateMs", "cacheTTL",
	"center", "channelKeys", "channelKeysPath", "channelsCache", "clientRegions", "clientRfSamples", "clientRxObservations",
	"compression", "corsAllowedOrigins", "customizer", "debugAffinity", "defaultRegion", "distThresholds", "externalUrls", "foreignAdverts",
	"hashChannels", "hashRegions", "healthThresholds", "hiddenNamePrefixes", "home", "https", "iataWarnIntervalSec", "ingestBufferSize",
	"knownChannelsRefreshMs", "knownChannelsUrl", "limits", "listLimits", "liveMap", "logLevel", "map", "mapDarkTileProvider",
	"mapDefaults", "markerStroke", "maxHopDist", "maxNodes", "metrics", "mqtt", "mqttSources",
	"nodeBlacklist", "nodeColors", "observerIATAWhitelist", "observersCache", "packetStore", "perfSlowMs",
	"port", "propagationBufferMs", "regions", "resolvedPath", "roles", "snapshotDir", "snrThresholds", "theme", "themeDark",
	"tiles", "timestamps", "typeColors", "validateSignatures", "webSocket", "wsReconnectMs", "zoom",
}

// SharedTopLevelKeys returns the JSON names of the fields of Config.
func SharedTopLevelKeys() []string {
	t := reflect.TypeOf(Config{})
	keys := make([]string, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		keys = append(keys, name)
	}
	slices.Sort(keys)
	return keys
}

// KnownTopLevelKeys reports whether key is a top-level key of config.json that
// some service reads. Keys that start with an underscore are operator notes.
func KnownTopLevelKeys(key string) bool {
	if strings.HasPrefix(key, "_") {
		return true
	}
	for _, k := range SharedTopLevelKeys() {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	for _, k := range OtherTopLevelKeys {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	return false
}

// Parse reads config.json text. warnings lists every key that no service knows
// and every key inside a shared section that the section has no field for.
func Parse(data []byte) (cfg *Config, warnings []string, err error) {
	cfg = &Config{}
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, nil, err
	}
	if err := cfg.Jobs.Validate(); err != nil {
		return nil, nil, err
	}
	if err := cfg.Nodes.Validate(); err != nil {
		return nil, nil, err
	}

	warnings = append(warnings, cfg.Jobs.Deprecations()...)
	if cfg.PruneQueuePath != "" {
		warnings = append(warnings, `config: "pruneQueuePath" is deprecated and ignored: set "internalApi" so the server can reach analytics`)
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return nil, nil, err
	}
	shared := reflect.TypeOf(*cfg)
	fields := jsonFields(shared)
	for _, key := range sortedKeys(top) {
		field, isShared := fields[strings.ToLower(key)]
		switch {
		case isShared:
			for _, path := range unknownKeys(top[key], field, key) {
				warnings = append(warnings, fmt.Sprintf("config: unknown key %q is ignored", path))
			}
		case !KnownTopLevelKeys(key):
			warnings = append(warnings, fmt.Sprintf("config: unknown key %q is ignored", key))
		}
	}
	return cfg, warnings, nil
}

// Load reads the file at path. A missing file gives the zero Config and a
// warning, so a service can start from environment variables alone.
func Load(path string) (cfg *Config, warnings []string, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &Config{}, []string{fmt.Sprintf("config file %s not found, using defaults", path)}, nil
		}
		return nil, nil, fmt.Errorf("reading config %s: %w", path, err)
	}
	cfg, warnings, err = Parse(data)
	if err != nil {
		return nil, nil, fmt.Errorf("parsing config %s: %w", path, err)
	}
	return cfg, warnings, nil
}

// ForeignBufferKm is the geofilter's bufferKm, or zero when no geofilter is
// configured: the buffer inside which a node is not counted as foreign.
func (c *Config) ForeignBufferKm() float64 {
	if c == nil || c.GeoFilter == nil {
		return 0
	}
	return c.GeoFilter.BufferKm
}

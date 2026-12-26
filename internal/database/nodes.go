package database

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/geofilter"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5/pgtype"
)

// normalizeKey is the stored form of a public key.
func normalizeKey(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// normalizeKeys returns the stored form of each public key.
// normalizeKeys returns the stored form of each public key; nil stays nil.
func normalizeKeys(keys []string) []string {
	if keys == nil {
		return nil
	}
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = normalizeKey(k)
	}
	return out
}

// CreateOrUpdateNode inserts a node or updates its name, role, position and
// last_seen. last_seen never advances past IngestNow.
func (db *DB) CreateOrUpdateNode(ctx context.Context, n nodes.Input) error {
	if n.IngestNow.IsZero() {
		n.IngestNow = time.Now().UTC()
	}
	rx := n.RxTime
	if rx.IsZero() {
		rx = n.IngestNow // zero means "no envelope time": use ingest time
	}

	n.PublicKey = normalizeKey(n.PublicKey)
	if n.PublicKey == "" {
		return errors.New("node public key is empty")
	}
	var role *types.NodeRole
	if n.Role != "" {
		role = &n.Role
	}

	return db.q.CreateOrUpdateNode(ctx, pgdb.CreateOrUpdateNodeParams{
		PublicKey: n.PublicKey,
		Name:      toPgTextIfNotEmpty(n.Name),
		Role:      role,
		Lat:       toPgFloat8Ptr(n.Lat),
		Lon:       toPgFloat8Ptr(n.Lon),
		RxTime:    rx,
		IngestNow: n.IngestNow,
	})
}

func (db *DB) IncrementNodeAdvertCount(ctx context.Context, pubKey string) error {
	return db.q.IncrementNodeAdvertCount(ctx, normalizeKey(pubKey))
}

func (db *DB) TouchNodeLastSeen(ctx context.Context, pubkey string, rxTime time.Time) (int64, error) {
	return db.q.UpdateNodeLastSeen(ctx, pgdb.UpdateNodeLastSeenParams{
		LastSeen:  rxTime,
		PublicKey: normalizeKey(pubkey),
	})
}

func (db *DB) SetForeignAdvert(ctx context.Context, pubKey string) error {
	return db.q.SetForeignAdvert(ctx, normalizeKey(pubKey))
}

func (db *DB) UpdateNodeDefaultScope(ctx context.Context, pubkey, scope string) error {
	return db.q.UpdateNodeDefaultScope(ctx, pgdb.UpdateNodeDefaultScopeParams{
		PublicKey: normalizeKey(pubkey),
		Scope:     scope,
	})
}

// UpdateNodeMultibyteCaps applies the capabilities in one statement and returns
// how many rows actually changed. A node that doesn't exist is skipped, and a
// node whose stored value already matches is left untouched.
func (db *DB) UpdateNodeMultibyteCaps(ctx context.Context, caps []nodes.MultibyteCap) (int64, error) {
	if len(caps) == 0 {
		return 0, nil
	}
	keys := make([]string, len(caps))
	sups := make([]int32, len(caps))
	evid := make([]string, len(caps))
	for i, c := range caps {
		keys[i], sups[i], evid[i] = normalizeKey(c.PublicKey), c.Sup, c.Evidence
	}
	return db.q.UpdateNodeMultibyteCaps(ctx, pgdb.UpdateNodeMultibyteCapsParams{
		Pubkeys:  keys,
		Sups:     sups,
		Evidence: evid,
	})
}

func (db *DB) DeleteNodesByPubkeys(ctx context.Context, pubkeys []string) (int64, error) {
	if len(pubkeys) == 0 {
		return 0, nil
	}
	return db.q.DeleteNodesByPubkeys(ctx, normalizeKeys(pubkeys))
}

func (db *DB) ListMultibyteCapNodes(ctx context.Context) ([]nodes.MultibyteNode, error) {
	rows, err := db.q.ListMultibyteCapNodes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]nodes.MultibyteNode, 0, len(rows))
	for _, r := range rows {
		n := nodes.MultibyteNode{
			Pubkey:   r.PublicKey,
			Name:     r.Name,
			Sup:      int(r.MultibyteSup),
			Evidence: r.MultibyteEvidence,
			LastSeen: r.LastSeen.UTC(),
		}
		if r.Role != nil {
			n.Role = *r.Role
		}
		out = append(out, n)
	}
	return out, nil
}

// GetNodeLocationsByKeys returns the role and position of only the given public keys.
// This avoids fetching ALL nodes when only a few keys need to be matched.
// Nodes without coordinates are included (with a nil Position); unknown keys are absent.
func (db *DB) GetNodeLocationsByKeys(ctx context.Context, keys []string) (map[string]nodes.Location, error) {
	result := make(map[string]nodes.Location)
	if len(keys) == 0 {
		return result, nil
	}

	rows, err := db.q.ListNodeLocationsByKeys(ctx, normalizeKeys(keys))
	if err != nil {
		return nil, fmt.Errorf("node locations by keys: %w", err)
	}
	for _, r := range rows {
		result[r.PublicKey] = nodes.Location{
			PublicKey: r.PublicKey,
			Role:      r.Role,
			Position:  positionOrNil(fromPgFloat8(r.Lat), fromPgFloat8(r.Lon)),
		}
	}
	return result, nil
}

// GetRoleCounts counts the nodes heard within activeWindow before now, by role
// (matches /api/stats).
func (d *DB) GetRoleCounts(ctx context.Context, now time.Time, activeWindow time.Duration) (nodes.RoleCounts, error) {
	since := now.Add(-activeWindow)
	return d.roleCounts(ctx, &since)
}

// GetAllRoleCounts counts every node, no time filter (matches /api/nodes).
func (d *DB) GetAllRoleCounts(ctx context.Context) (nodes.RoleCounts, error) {
	return d.roleCounts(ctx, nil)
}

func (d *DB) roleCounts(ctx context.Context, activeSince *time.Time) (nodes.RoleCounts, error) {
	var since pgtype.Timestamptz // zero value is Valid=false, sent as SQL NULL
	if activeSince != nil {
		since = pgtype.Timestamptz{Time: *activeSince, Valid: true}
	}
	rows, err := d.q.CountNodesByRole(ctx, since)
	if err != nil {
		return nodes.RoleCounts{}, fmt.Errorf("count nodes by role: %w", err)
	}
	var rc nodes.RoleCounts
	for _, r := range rows {
		switch r.Role {
		case "repeater":
			rc.Repeaters = int(r.N)
		case "room":
			rc.Rooms = int(r.N)
		case "companion":
			rc.Companions = int(r.N)
		case "sensor":
			rc.Sensors = int(r.N)
		}
	}
	return rc, nil
}

// ListNodes returns a filtered, sorted page of nodes and the total number of
// nodes matching the filters (ignoring Limit and Offset).
func (db *DB) ListNodes(ctx context.Context, p nodes.ListParams) ([]nodes.Node, int64, error) {
	if p.Limit <= 0 {
		p.Limit = 50
	}
	if p.Offset < 0 {
		p.Offset = 0
	}
	excludeKeys := normalizeKeys(p.ExcludeKeys)
	sort := string(nodes.SortLastSeen)
	switch p.Sort {
	case nodes.SortName, nodes.SortPacketCount:
		sort = string(p.Sort)
	}

	var role, search *string
	if p.Role != "" {
		role = &p.Role
	}
	if p.Search != "" {
		search = &p.Search
	}

	hiddenPrefixes := make([]string, 0, len(p.ExcludeNamePrefixes))
	for _, prefix := range p.ExcludeNamePrefixes {
		if trimmed := strings.TrimSpace(prefix); trimmed != "" {
			hiddenPrefixes = append(hiddenPrefixes, trimmed)
		}
	}

	total, err := db.q.CountNodes(ctx, pgdb.CountNodesParams{
		Role:           toPgTextPtr(role),
		Search:         toPgTextPtr(search),
		Before:         toPgTimestamptzPtr(p.Before),
		HeardSince:     toPgTimestamptzPtr(p.HeardSince),
		Regions:        p.Regions,
		ExcludeKeys:    excludeKeys,
		HiddenPrefixes: hiddenPrefixes,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("count nodes: %w", err)
	}

	rows, err := db.q.ListNodes(ctx, pgdb.ListNodesParams{
		Role:           toPgTextPtr(role),
		Search:         toPgTextPtr(search),
		Before:         toPgTimestamptzPtr(p.Before),
		HeardSince:     toPgTimestamptzPtr(p.HeardSince),
		Regions:        p.Regions,
		ExcludeKeys:    excludeKeys,
		HiddenPrefixes: hiddenPrefixes,
		Sort:           sort,
		RowLimit:       int32(p.Limit),
		RowOffset:      int32(p.Offset),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("list nodes: %w", err)
	}

	list := make([]nodes.Node, 0, len(rows))
	for _, r := range rows {
		list = append(list, nodeFromRow(r))
	}
	return list, total, nil
}

func nodeFromRow(r pgdb.NodesWithTelemetry) nodes.Node {
	return nodes.Node{
		PublicKey:         r.PublicKey,
		Name:              fromPgText(r.Name),
		Role:              r.Role,
		Lat:               fromPgFloat8(r.Lat),
		Lon:               fromPgFloat8(r.Lon),
		LastSeen:          r.LastSeen.UTC(),
		FirstSeen:         r.FirstSeen.UTC(),
		AdvertCount:       int(r.AdvertCount),
		BatteryMv:         fromPgInt4(r.BatteryMv),
		TemperatureC:      fromPgFloat8(r.TemperatureC),
		Foreign:           r.ForeignAdvert, // adjust to the column type
		DefaultScope:      fromPgText(r.DefaultScope),
		ConfiguredScope:   r.ConfiguredScope,
		ConfiguredScopeAt: utcPtr(r.ConfiguredScopeAt),
	}
}

// ListNodePositions returns every node that has a real GPS position: the public
// key and the position.
func (db *DB) ListNodePositions(ctx context.Context) ([]nodes.Location, error) {
	rows, err := db.q.ListNodeCoordinates(ctx)
	if err != nil {
		return nil, fmt.Errorf("list node positions: %w", err)
	}
	out := make([]nodes.Location, 0, len(rows))
	for _, r := range rows {
		out = append(out, nodes.Location{
			PublicKey: r.PublicKey,
			Position:  &nodes.Position{Lat: r.Lat, Lon: r.Lon},
		})
	}
	return out, nil
}

// GetNodePubkeysInArea returns public keys of nodes whose GPS coordinates pass the
// given geo filter (a polygon or a bounding box).
func (d *DB) GetNodePubkeysInArea(ctx context.Context, gf *geofilter.Config) ([]string, error) {
	rows, err := d.q.ListNodeCoordinates(ctx)
	if err != nil {
		return nil, err
	}
	var result []string
	for _, r := range rows {
		if geofilter.PassesFilter(r.Lat, r.Lon, gf) {
			result = append(result, r.PublicKey)
		}
	}
	return result, nil
}

// SearchNodes searches nodes by name substring or public-key prefix,
// most recently seen first. limit <= 0 means 10.
func (db *DB) SearchNodes(ctx context.Context, query string, limit int) ([]nodes.Node, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := db.q.SearchNodes(ctx, pgdb.SearchNodesParams{
		Query:    query,
		RowLimit: int32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("search nodes: %w", err)
	}
	list := make([]nodes.Node, 0, len(rows))
	for _, r := range rows {
		list = append(list, nodeFromRow(r))
	}
	return list, nil
}

// GetNodeByPrefix resolves a hex prefix (>= 8 chars) to a unique node.
// It returns (node, ambiguous, err): when several nodes share the prefix it
// returns (nil, true, nil); when none do, or the prefix is too short or not
// hex, (nil, false, nil). Used by the short-URL feature (issue #772).
//
// Trade-off vs an opaque ID lookup table: prefixes are stable across
// restarts, self-describing (no allocator needed), and resolve to the
// authoritative pubkey on the server. Cost: ambiguity grows with the node
// directory; we mitigate with a hard 8-hex-char (32-bit) minimum and surface
// 409 Conflict when collisions occur.
func (db *DB) GetNodeByPrefix(ctx context.Context, prefix string, minHexLen int) (*nodes.Node, bool, error) {
	if len(prefix) < minHexLen {
		return nil, false, nil
	}
	for _, c := range prefix {
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return nil, false, nil
		}
	}
	rows, err := db.q.FindNodesByKeyPrefix(ctx, normalizeKey(prefix))
	if err != nil {
		return nil, false, fmt.Errorf("find node by prefix: %w", err)
	}
	switch len(rows) {
	case 0:
		return nil, false, nil
	case 1:
		n := nodeFromRow(rows[0])
		return &n, false, nil
	default:
		return nil, true, nil
	}
}

// GetNodeByPubkey returns a single node, or ErrNotFound when there is none.
func (db *DB) GetNodeByPubkey(ctx context.Context, pubkey string) (*nodes.Node, error) {
	row, err := db.q.GetNodeByPublicKey(ctx, normalizeKey(pubkey))
	if err != nil {
		if err = notFound(err); errors.Is(err, ErrNotFound) {
			return nil, err
		}
		return nil, fmt.Errorf("get node %s: %w", pubkey, err)
	}
	n := nodeFromRow(row)
	return &n, nil
}

func (db *DB) ListNodeHealth(ctx context.Context) ([]nodes.Health, error) {
	rows, err := db.q.ListNodeHealth(ctx)
	if err != nil {
		return nil, fmt.Errorf("list node health: %w", err)
	}
	out := make([]nodes.Health, len(rows))
	for i, r := range rows {
		role := types.RoleUnknown
		if r.Role != nil {
			role = *r.Role
		}
		out[i] = nodes.Health{Role: role, LastSeen: r.LastSeen.UTC()}
	}
	return out, nil
}

// ListNodesForGeoPrune returns every node with its name and position (nil when it has
// no coordinates) for geo-filter evaluation.
func (db *DB) ListNodesForGeoPrune(ctx context.Context) ([]nodes.Location, error) {
	rows, err := db.q.ListNodesForGeoPrune(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]nodes.Location, 0, len(rows))
	for _, r := range rows {
		out = append(out, nodes.Location{
			PublicKey: r.PublicKey,
			Name:      r.Name,
			Position:  positionOrNil(fromPgFloat8(r.Lat), fromPgFloat8(r.Lon)),
		})
	}
	return out, nil
}

// MatchNodesByPrefix maps each lowercase hex prefix to its matches. Prefixes
// with no node are absent from the map.
func (db *DB) MatchNodesByPrefix(ctx context.Context, prefixes []string) (map[string]nodes.PrefixMatch, error) {
	prefixes = normalizeKeys(prefixes)
	rows, err := db.q.MatchNodesByPrefix(ctx, prefixes)
	if err != nil {
		return nil, err
	}
	out := make(map[string]nodes.PrefixMatch, len(rows))
	for _, r := range rows {
		out[r.Prefix] = nodes.PrefixMatch{Pubkey: r.PublicKey, Name: r.Name, Matches: int(r.Matches)}
	}
	return out, nil
}

// ListNodeIdentities resolves name and role for pubkeys in one query, keyed by
// lowercase pubkey. A pubkey with no nodes row (deleted, pruned) is absent from
// the map; callers treat a missing entry as the zero nodes.Identity.
func (db *DB) ListNodeIdentities(ctx context.Context, pubkeys []string) (map[string]nodes.Identity, error) {
	out := make(map[string]nodes.Identity, len(pubkeys))
	if len(pubkeys) == 0 {
		return out, nil
	}
	rows, err := db.q.ListNodeIdentities(ctx, normalizeKeys(pubkeys))
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		out[normalizeKey(r.PublicKey)] = nodes.Identity{
			Name: fromPgText(r.Name),
			Role: r.Role,
		}
	}
	return out, nil
}

// ResolveNodePubkeys maps each pubkey-or-name in inputs to a node's public key.
// An input that matches no node maps to itself, so callers can look up by
// whatever the client sent.
func (db *DB) ResolveNodePubkeys(ctx context.Context, inputs []string) (map[string]string, error) {
	out := make(map[string]string, len(inputs))
	for _, in := range inputs {
		out[in] = in
	}
	if len(inputs) == 0 {
		return out, nil
	}
	rows, err := db.q.ResolveNodePubkeys(ctx, inputs)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		out[r.Input] = r.PublicKey
	}
	return out, nil
}

// ResolveNodePubkey is ResolveNodePubkeys for one input.
func (db *DB) ResolveNodePubkey(ctx context.Context, input string) (string, error) {
	m, err := db.ResolveNodePubkeys(ctx, []string{input})
	if err != nil {
		return "", err
	}
	return m[input], nil
}

// ListAllNodes returns every node, ordered by public key.
func (db *DB) ListAllNodes(ctx context.Context) ([]nodes.Node, error) {
	rows, err := db.q.ListAllNodes(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]nodes.Node, 0, len(rows))
	for _, r := range rows {
		list = append(list, nodeFromRow(r))
	}
	return list, nil
}

// positionOrNil is the position of a node whose stored latitude and longitude are
// both set, exactly as stored: unlike nodes.PositionOf it does not reject out-of-range
// values or (0, 0), because the geo-filter prune must see every coordinate.
func positionOrNil(lat, lon *float64) *nodes.Position {
	if lat == nil || lon == nil {
		return nil
	}
	return &nodes.Position{Lat: *lat, Lon: *lon}
}

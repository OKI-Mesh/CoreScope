package database

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Route lists for the scope queries. Transport routes can carry transport_code_1;
// flood routes append hops (zero-hop adverts go out as DIRECT and are not flooded).
var (
	transportRoutes    = []int32{int32(types.RouteTransportFlood), int32(types.RouteTransportDirect)}
	nonTransportRoutes = []int32{int32(types.RouteFlood), int32(types.RouteDirect)}
	floodRoutes        = []int32{int32(types.RouteTransportFlood), int32(types.RouteFlood)}
)

type ScopeSummary struct {
	TransportTotal int64
	Scoped         int64 // transport transmissions with a scope name, including UnknownScope
	Unscoped       int64 // includes every non-transport transmission (#1838)
	UnknownScope   int64 // scoped, but the name did not match a known region
}

type ScopeRegionCount struct {
	Name  string
	Count int64
}

type ScopeTimePoint struct {
	T        time.Time // bucket start, UTC
	Scoped   int64
	Unscoped int64
}

type ScopeAdvertRoleCount struct {
	Role         string
	Unscoped     int64
	UnknownScope int64
	Named        int64
}

type ScopeStats struct {
	Summary       ScopeSummary
	ByRegion      []ScopeRegionCount
	TimeSeries    []ScopeTimePoint
	AdvertsByRole []ScopeAdvertRoleCount
}

// UpsertNeighborsReportRegions records the regions an observer's neighbors
// report says a node forwards. The row is kept up to date in place, one per
// target and observer, and nothing is stored for a node this instance has not
// seen. A report older than the one on file from the same observer changes
// nothing.
func (db *DB) UpsertNeighborsReportRegions(ctx context.Context, target, observer string, regions []string, reportedAt, now time.Time) error {
	err := db.q.UpsertNeighborsReportRegions(ctx, pgdb.UpsertNeighborsReportRegionsParams{
		Target:     normalizeKey(target),
		RxPubkey:   normalizeKey(observer),
		ObservedAt: reportedAt,
		IngestedAt: now,
		Regions:    regions,
	})
	if err != nil {
		return fmt.Errorf("upsert neighbors report regions for %s: %w", target, err)
	}
	return nil
}

// AllCurrentDeclaredRegions returns the newest answer for each node across the
// neighbors reports and the client answers, keyed by lowercase target because
// the client answers are filled by an external collector whose casing is not
// controlled. When two answers are equally new the neighbors report wins. The
// result is sorted by target and is never nil.
func (db *DB) AllCurrentDeclaredRegions(ctx context.Context) ([]scopes.Declaration, error) {
	rows, err := db.q.ListCurrentDeclaredRegions(ctx)
	if err != nil {
		return nil, fmt.Errorf("list current declared regions: %w", err)
	}
	out := make([]scopes.Declaration, len(rows))
	for i, r := range rows {
		out[i] = scopes.Declaration{
			Target:     r.Target,
			ObservedAt: r.ObservedAt.UTC(),
			Regions:    r.Regions,
			Truncated:  r.Truncated,
		}
	}
	return out, nil
}

// GetScopeStats returns scope statistics for transmissions first seen at or after since.
// bucket is the time-series bucket width: a whole number of seconds, at least one.
func (db *DB) GetScopeStats(ctx context.Context, since time.Time, bucket time.Duration) (*ScopeStats, error) {
	if bucket < time.Second || bucket%time.Second != 0 || bucket/time.Second > math.MaxInt32 {
		return nil, fmt.Errorf("scope stats: bucket %v must be a whole number of seconds, at least one", bucket)
	}

	sum, err := db.q.GetScopeSummary(ctx, pgdb.GetScopeSummaryParams{
		TransportRoutes:    transportRoutes,
		NonTransportRoutes: nonTransportRoutes,
		Since:              since,
	})
	if err != nil {
		return nil, fmt.Errorf("scope summary query: %w", err)
	}
	st := &ScopeStats{
		Summary: ScopeSummary{
			TransportTotal: sum.TransportTotal,
			Scoped:         sum.Scoped,
			Unscoped:       sum.Unscoped + sum.NonTransport,
			UnknownScope:   sum.UnknownScope,
		},
	}

	regions, err := db.q.ListScopeRegionCounts(ctx, pgdb.ListScopeRegionCountsParams{
		TransportRoutes: transportRoutes,
		Since:           since,
	})
	if err != nil {
		return nil, fmt.Errorf("scope byRegion query: %w", err)
	}
	st.ByRegion = make([]ScopeRegionCount, 0, len(regions))
	for _, r := range regions {
		st.ByRegion = append(st.ByRegion, ScopeRegionCount{Name: r.Name, Count: r.Cnt})
	}

	points, err := db.q.ListScopeTimeSeries(ctx, pgdb.ListScopeTimeSeriesParams{
		BucketSecs:      int32(bucket / time.Second),
		TransportRoutes: transportRoutes,
		Since:           since,
	})
	if err != nil {
		return nil, fmt.Errorf("scope timeseries query: %w", err)
	}
	st.TimeSeries = make([]ScopeTimePoint, 0, len(points))
	for _, p := range points {
		st.TimeSeries = append(st.TimeSeries, ScopeTimePoint{T: p.Bucket.UTC(), Scoped: p.Scoped, Unscoped: p.Unscoped})
	}

	roles, err := db.q.ListScopeAdvertsByRole(ctx, pgdb.ListScopeAdvertsByRoleParams{
		PayloadType: int32(types.PayloadADVERT),
		FloodRoutes: floodRoutes,
		Since:       since,
	})
	if err != nil {
		return nil, fmt.Errorf("scope advertsByRole query: %w", err)
	}
	st.AdvertsByRole = make([]ScopeAdvertRoleCount, 0, len(roles))
	for _, r := range roles {
		st.AdvertsByRole = append(st.AdvertsByRole, ScopeAdvertRoleCount{
			Role: r.Role, Unscoped: r.Unscoped, UnknownScope: r.UnknownScope, Named: r.Named,
		})
	}
	return st, nil
}

// ScopeAuditQuery selects the forwarder hops to read.
type ScopeAuditQuery struct {
	Since      time.Time
	Prefixes   []string // hop prefixes to look for, any case; lowercased before matching
	MinHopLen  int
	RouteTypes []types.RouteType
}

// ListScopeAuditHops returns one row per distinct (transmission, hop) where a hop
// of at least MinHopLen characters equals one of the prefixes, for transmissions
// first seen at or after Since on the given route types.
func (db *DB) ListScopeAuditHops(ctx context.Context, q ScopeAuditQuery) ([]scopes.Hop, error) {
	if q.MinHopLen < 0 || q.MinHopLen > math.MaxInt32 {
		return nil, fmt.Errorf("scope audit min hop length %d out of range", q.MinHopLen)
	}
	prefixes := make([]string, 0, len(q.Prefixes))
	for _, p := range q.Prefixes {
		if p = normalizeKey(p); p != "" {
			prefixes = append(prefixes, p)
		}
	}
	if len(prefixes) == 0 {
		return []scopes.Hop{}, nil
	}
	routeTypes := make([]int32, len(q.RouteTypes))
	for i, rt := range q.RouteTypes {
		routeTypes[i] = int32(rt)
	}
	rows, err := db.q.ListScopeAuditHops(ctx, pgdb.ListScopeAuditHopsParams{
		Since:      q.Since,
		RouteTypes: routeTypes,
		MinHopLen:  int32(q.MinHopLen),
		Prefixes:   prefixes,
	})
	if err != nil {
		return nil, fmt.Errorf("list scope audit hops: %w", err)
	}
	out := make([]scopes.Hop, 0, len(rows))
	for _, r := range rows {
		hop := scopes.Hop{TxID: r.TransmissionID, Hop: r.Hop, ScopeName: r.ScopeName.String, FirstSeen: r.FirstSeen.UTC()}
		if r.ScopeMatch.Valid {
			hop.Match = scopes.Reason(r.ScopeMatch.String)
		}
		out = append(out, hop)
	}
	return out, nil
}

-- name: ListCurrentDeclaredRegions :many
-- The newest answer for each target across both sources. Targets are compared in
-- lower case because client answers arrive with the casing the collector used.
-- When two answers are equally new, the neighbors report wins.
SELECT DISTINCT ON (lower(target)) lower(target)::text AS target, observed_at, regions::text[] AS regions, truncated
FROM node_declared_regions
ORDER BY lower(target), observed_at DESC, (source = 'neighbors_report') DESC;

-- name: UpsertNeighborsReportRegions :exec
-- What an observer's neighbors report said a node forwards. Nothing is stored
-- for a node this instance has not seen. An answer older than the one on file
-- from the same observer, or one at the same instant, changes nothing.
INSERT INTO node_declared_regions (target, source, rx_pubkey, observed_at, ingested_at, regions)
SELECT n.public_key, 'neighbors_report', sqlc.arg(rx_pubkey)::text, sqlc.arg(observed_at)::timestamptz, sqlc.arg(ingested_at)::timestamptz,
       sqlc.arg(regions)::text[]
FROM nodes n
WHERE n.public_key = sqlc.arg(target)::text
ON CONFLICT (target, rx_pubkey) WHERE source = 'neighbors_report' DO UPDATE SET
    observed_at = EXCLUDED.observed_at,
    ingested_at = EXCLUDED.ingested_at,
    regions     = EXCLUDED.regions
WHERE node_declared_regions.observed_at < EXCLUDED.observed_at;

-- name: UpsertScope :exec
-- Widens a scope's first_seen and last_seen, so repeated and out-of-order calls
-- change nothing they should not.
INSERT INTO scopes (scope_name, first_seen, last_seen)
VALUES (sqlc.arg(scope_name)::text, sqlc.arg(seen_at)::timestamptz, sqlc.arg(seen_at)::timestamptz)
ON CONFLICT (scope_name) DO UPDATE SET
    first_seen = LEAST(scopes.first_seen, EXCLUDED.first_seen),
    last_seen  = GREATEST(scopes.last_seen, EXCLUDED.last_seen)
WHERE scopes.first_seen > EXCLUDED.first_seen OR scopes.last_seen < EXCLUDED.last_seen;

-- name: GetScopeSummary :one
-- One scan of the window. Non-transport routes never carry transport_code_1, so
-- they are inherently unscoped (#1838); the DB layer folds them into Unscoped.
SELECT
    count(*) FILTER (WHERE route_type = ANY(sqlc.arg(transport_routes)::int[])) AS transport_total,
    count(scope_match) FILTER (WHERE route_type = ANY(sqlc.arg(transport_routes)::int[])) AS scoped,
    count(*) FILTER (WHERE route_type = ANY(sqlc.arg(transport_routes)::int[]) AND scope_match IS NULL) AS unscoped,
    count(*) FILTER (WHERE route_type = ANY(sqlc.arg(transport_routes)::int[]) AND scope_match IN ('none', 'ambiguous')) AS unknown_scope,
    count(*) FILTER (WHERE route_type = ANY(sqlc.arg(non_transport_routes)::int[])) AS non_transport
FROM transmissions
WHERE first_seen >= sqlc.arg(since)::timestamptz;

-- name: ListScopeRegionCounts :many
SELECT scope_name::text AS name, count(*) AS cnt
FROM transmissions
WHERE route_type = ANY(sqlc.arg(transport_routes)::int[])
  AND scope_name IS NOT NULL
  AND first_seen >= sqlc.arg(since)::timestamptz
GROUP BY scope_name
ORDER BY cnt DESC, scope_name;

-- name: ListScopeTimeSeries :many
-- Buckets are aligned to the Unix epoch in UTC, whatever the session time zone.
SELECT
    date_bin(sqlc.arg(bucket_secs)::int * interval '1 second', first_seen, TIMESTAMPTZ '1970-01-01 00:00:00+00')::timestamptz AS bucket,
    count(scope_match) AS scoped,
    count(*) FILTER (WHERE scope_match IS NULL) AS unscoped
FROM transmissions
WHERE route_type = ANY(sqlc.arg(transport_routes)::int[])
  AND first_seen >= sqlc.arg(since)::timestamptz
GROUP BY 1
ORDER BY 1;

-- name: ListScopeAdvertsByRole :many
-- #1979: flood adverts by sender role, split by the three scope states.
SELECT
    COALESCE(NULLIF(n.role, ''), 'unknown')::text AS role,
    count(*) FILTER (WHERE t.scope_match IS NULL) AS unscoped,
    count(*) FILTER (WHERE t.scope_match IN ('none', 'ambiguous')) AS unknown_scope,
    count(*) FILTER (WHERE t.scope_name IS NOT NULL) AS named
FROM transmissions t
LEFT JOIN nodes n ON n.public_key = t.from_pubkey
WHERE t.payload_type = sqlc.arg(payload_type)::int
  AND t.route_type = ANY(sqlc.arg(flood_routes)::int[])
  AND t.first_seen >= sqlc.arg(since)::timestamptz
GROUP BY 1
ORDER BY count(*) DESC, 1;

-- name: ListScopeAuditHops :many
-- The prefixes are joined as a set. Testing them with `hop_prefixes && array` and
-- `hop = ANY(array)` is not equivalent in cost: `&&` compares the two arrays element
-- by element, and the planner prices it as one cheap call, so with thousands of
-- prefixes it picks a plan that runs that comparison on every observation of the
-- window (seven days took over half an hour on 8.8 million observations). A join
-- against unnest() is hashed whatever the plan type, and returns the same rows: a
-- hop equal to one of the prefixes is exactly an overlap.
SELECT DISTINCT t.id AS transmission_id,
       h.hop::text AS hop,
       t.scope_name,
       t.scope_match,
       t.first_seen
FROM transmissions t
JOIN observations o ON o.transmission_id = t.id
CROSS JOIN LATERAL unnest(o.hop_prefixes) AS h(hop)
JOIN unnest(sqlc.arg(prefixes)::text[]) AS p(prefix) ON p.prefix = h.hop
WHERE t.first_seen >= sqlc.arg(since)
  AND t.route_type = ANY(sqlc.arg(route_types)::int[])
  AND length(h.hop) >= sqlc.arg(min_hop_len)::int
ORDER BY transmission_id, hop;
-- name: UpdateNodeLastSeen :execrows
UPDATE nodes
SET last_seen = sqlc.arg(last_seen)
WHERE public_key = sqlc.arg(public_key)
  AND last_seen < sqlc.arg(last_seen);


-- name: CreateOrUpdateNode :exec
INSERT INTO nodes (public_key, name, role, lat, lon, last_seen, first_seen)
VALUES (
    sqlc.arg(public_key),
    sqlc.narg(name),
    sqlc.narg(role),
    sqlc.narg(lat),
    sqlc.narg(lon),
    LEAST(sqlc.arg(rx_time)::timestamptz, sqlc.arg(ingest_now)::timestamptz),
    LEAST(sqlc.arg(rx_time)::timestamptz, sqlc.arg(ingest_now)::timestamptz)
)
ON CONFLICT (public_key) DO UPDATE SET
    name      = COALESCE(sqlc.narg(name), nodes.name),
    role      = COALESCE(sqlc.narg(role), nodes.role),
    lat       = COALESCE(sqlc.narg(lat), nodes.lat),
    lon       = COALESCE(sqlc.narg(lon), nodes.lon),
    last_seen = LEAST(
                    GREATEST(nodes.last_seen, sqlc.arg(rx_time)::timestamptz),
                    sqlc.arg(ingest_now)::timestamptz
                );
                
-- name: IncrementNodeAdvertCount :exec
UPDATE nodes SET advert_count = advert_count + 1 WHERE public_key = sqlc.arg(public_key);

-- name: SetForeignAdvert :exec
UPDATE nodes SET foreign_advert = true WHERE public_key = $1;

-- name: UpdateNodeDefaultScope :exec
UPDATE nodes
SET default_scope = sqlc.arg(scope)::text
WHERE public_key = sqlc.arg(public_key)
  AND default_scope IS DISTINCT FROM sqlc.arg(scope)::text;

-- name: UpdateNodeMultibyteCaps :execrows
WITH v AS (
    SELECT unnest(sqlc.arg(pubkeys)::text[])  AS public_key,
           unnest(sqlc.arg(sups)::int[])      AS sup,
           unnest(sqlc.arg(evidence)::text[]) AS evidence
)
UPDATE nodes n
SET multibyte_sup      = v.sup,
    multibyte_evidence = NULLIF(v.evidence, '')
FROM v
WHERE n.public_key = v.public_key
  AND n.multibyte_sup <= v.sup  -- never downgrade: confirmed (2) stays above suspected (1)
  AND (n.multibyte_sup, n.multibyte_evidence)
      IS DISTINCT FROM (v.sup, NULLIF(v.evidence, ''));

-- name: DeleteNodesByPubkeys :execrows
-- The deleted nodes are written to removed_nodes in the same statement, and the
-- count returned is the number logged.
WITH links AS (
    DELETE FROM neighbor_links_daily
    WHERE sender = ANY(sqlc.arg(pubkeys)::text[])
       OR receiver = ANY(sqlc.arg(pubkeys)::text[])
), regions AS (
    DELETE FROM node_declared_regions
    WHERE target = ANY(sqlc.arg(pubkeys)::text[])
), gone AS (
    DELETE FROM nodes
    WHERE public_key = ANY(sqlc.arg(pubkeys)::text[])
    RETURNING public_key, name, role, lat, lon, first_seen, last_seen, advert_count
)
INSERT INTO removed_nodes (public_key, removed_at, name, role, lat, lon, first_seen, last_seen, advert_count)
SELECT public_key, now(), name, role, lat, lon, first_seen, last_seen, advert_count FROM gone;

-- name: ListMultibyteCapNodes :many
SELECT public_key,
       COALESCE(name, '')::text               AS name,
       role,
       last_seen,
       multibyte_sup::int                     AS multibyte_sup,
       COALESCE(multibyte_evidence, '')::text AS multibyte_evidence
FROM nodes
WHERE multibyte_sup > 0;

-- name: ListNodeLocationsByKeys :many
SELECT public_key, lat, lon, role
FROM nodes
WHERE public_key = ANY(sqlc.arg(keys)::text[]);

-- name: CountNodesByRole :many
-- active_since NULL = all nodes, no time filter.
SELECT role::text AS role, count(*)::bigint AS n
FROM nodes
WHERE sqlc.narg('active_since')::timestamptz IS NULL
   OR last_seen > sqlc.narg('active_since')::timestamptz
GROUP BY role;

-- name: CountActiveNodes :one
SELECT COUNT(*) FROM nodes WHERE last_seen >= sqlc.arg(active_since)::timestamptz;

-- name: LookupNode :one
SELECT public_key
FROM nodes
WHERE public_key = sqlc.narg(pubkey)::text
   OR name = sqlc.narg(name)::text
ORDER BY (public_key = sqlc.narg(pubkey)::text) DESC, public_key
LIMIT 1;

-- name: ListNodes :many
-- Filtered, sorted, paged node list. NULL filter = not applied.
-- sort: 'name', 'packetCount', anything else = last_seen.
-- NULLS clauses keep the long-standing ordering (NULLs smallest).
-- The page is chosen from the plain nodes table first; only those rows are then
-- read through nodes_with_telemetry. Selecting the view directly computed its
-- battery, temperature and declared-region lookups for every row up to
-- offset + limit, so each page cost more than the one before it.
WITH page AS (
    SELECT n.id
    FROM nodes n
    WHERE (sqlc.narg(role)::text IS NULL OR n.role = sqlc.narg(role)::text)
      AND (sqlc.narg(search)::text IS NULL
           OR strpos(lower(n.name), lower(sqlc.narg(search)::text)) > 0)
      AND (sqlc.narg(before)::timestamptz IS NULL OR n.first_seen <= sqlc.narg(before)::timestamptz)
      AND (sqlc.narg(heard_since)::timestamptz IS NULL OR n.last_seen > sqlc.narg(heard_since)::timestamptz)
      AND (COALESCE(cardinality(sqlc.narg(regions)::text[]), 0) = 0
           OR EXISTS (
                -- #1143: from_pubkey is the indexed column set at ingest for ADVERT rows
                SELECT 1
                FROM transmissions t
                JOIN observations o ON o.transmission_id = t.id
                JOIN observers obs ON obs.id = o.observer_idx
                WHERE t.from_pubkey = n.public_key
                  AND t.payload_type = 4
                  AND obs.iata = ANY(sqlc.narg(regions)::text[])
           ))
      AND n.public_key <> ALL(COALESCE(sqlc.narg(exclude_keys)::text[], '{}'))
      AND NOT EXISTS (
            SELECT 1
            FROM unnest(COALESCE(sqlc.narg(hidden_prefixes)::text[], '{}')) AS hp(prefix)
            WHERE starts_with(lower(COALESCE(n.name, '')), lower(hp.prefix))
      )
    ORDER BY
        CASE WHEN @sort::text = 'name' THEN n.name END ASC NULLS FIRST,
        CASE WHEN @sort::text = 'packetCount' THEN n.advert_count END DESC NULLS LAST,
        CASE WHEN @sort::text NOT IN ('name', 'packetCount') THEN n.last_seen END DESC,
        n.public_key ASC
    LIMIT sqlc.arg(row_limit)::bigint OFFSET sqlc.arg(row_offset)::bigint
)
SELECT v.*
FROM nodes_with_telemetry v
WHERE v.id = ANY(ARRAY(SELECT page.id FROM page))
ORDER BY
    CASE WHEN @sort::text = 'name' THEN v.name END ASC NULLS FIRST,
    CASE WHEN @sort::text = 'packetCount' THEN v.advert_count END DESC NULLS LAST,
    CASE WHEN @sort::text NOT IN ('name', 'packetCount') THEN v.last_seen END DESC,
    v.public_key ASC;

-- name: CountNodes :one
-- Same filters as ListNodes. Keep the two WHERE clauses in sync.
SELECT COUNT(*)::bigint
FROM nodes n
WHERE (sqlc.narg(role)::text IS NULL OR n.role = sqlc.narg(role)::text)
  AND (sqlc.narg(search)::text IS NULL
       OR strpos(lower(n.name), lower(sqlc.narg(search)::text)) > 0)
  AND (sqlc.narg(before)::timestamptz IS NULL OR n.first_seen <= sqlc.narg(before)::timestamptz)
  AND (sqlc.narg(heard_since)::timestamptz IS NULL OR n.last_seen > sqlc.narg(heard_since)::timestamptz)
  AND n.public_key <> ALL(COALESCE(sqlc.narg(exclude_keys)::text[], '{}'))
  AND NOT EXISTS (
        SELECT 1
        FROM unnest(COALESCE(sqlc.narg(hidden_prefixes)::text[], '{}')) AS hp(prefix)
        WHERE starts_with(lower(COALESCE(n.name, '')), lower(hp.prefix))
  )
  AND (COALESCE(cardinality(sqlc.narg(regions)::text[]), 0) = 0
       OR EXISTS (
            SELECT 1
            FROM transmissions t
            JOIN observations o ON o.transmission_id = t.id
            JOIN observers obs ON obs.id = o.observer_idx
            WHERE t.from_pubkey = n.public_key
              AND t.payload_type = 4
              AND obs.iata = ANY(sqlc.narg(regions)::text[])
       ));

-- name: ListNodeCoordinates :many
SELECT public_key, lat::float8 AS lat, lon::float8 AS lon
FROM nodes
WHERE lat IS NOT NULL
  AND lon IS NOT NULL
  AND NOT (lat = 0 AND lon = 0); 

-- name: SearchNodes :many
-- Nodes whose name contains the query (case-insensitive) or whose public key
-- starts with it. The query is a literal: % and _ have no special meaning.
SELECT *
FROM nodes_with_telemetry
WHERE strpos(lower(name), lower(@query::text)) > 0
   OR starts_with(public_key, lower(@query::text))
ORDER BY last_seen DESC, public_key ASC
LIMIT sqlc.arg(row_limit)::bigint;

-- name: FindNodesByKeyPrefix :many
-- At most two nodes whose public key starts with the prefix; two is enough to
-- tell "unique" from "ambiguous". The prefix is validated as hex by the
-- caller, so LIKE has no wildcard characters to worry about.
SELECT *
FROM nodes_with_telemetry
WHERE public_key LIKE @prefix::text || '%'
ORDER BY public_key
LIMIT 2;

-- name: GetNodeByPublicKey :one
SELECT *
FROM nodes_with_telemetry
WHERE public_key = @public_key::text;

-- name: ListNodeHealth :many
SELECT role, last_seen
FROM nodes;

-- name: ListNodesForGeoPrune :many
SELECT public_key, COALESCE(name, '')::text AS name, lat, lon
FROM nodes
ORDER BY name NULLS FIRST, public_key;

-- name: MatchNodesByPrefix :many
SELECT p.prefix::text AS prefix,
       count(DISTINCT n.public_key)::bigint AS matches,
       min(n.public_key)::text AS public_key,
       min(COALESCE(n.name, ''))::text AS name
FROM (SELECT unnest(sqlc.arg(prefixes)::text[]) AS prefix) AS p
JOIN nodes n ON n.public_key LIKE p.prefix || '%'
GROUP BY p.prefix;

-- name: ListNodeIdentities :many
SELECT public_key, name, role
FROM nodes
WHERE public_key = ANY(sqlc.arg(pubkeys)::text[]);

-- name: ResolveNodePubkeys :many
-- Maps each input (a pubkey or a node name) to a node's public key. Inputs that
-- match nothing are absent from the result. An exact pubkey match wins over a
-- name match, and among name matches the lowest pubkey wins, so the answer is
-- stable. (The original LIMIT 1 had no ORDER BY, so it was arbitrary.)
SELECT DISTINCT ON (i.input) i.input::text AS input, n.public_key
FROM (SELECT unnest(@inputs::text[]) AS input) AS i
JOIN nodes n ON n.public_key = lower(i.input) OR n.name = i.input
ORDER BY i.input, (n.public_key = lower(i.input)) DESC, n.public_key;

-- name: ListAllNodes :many
-- Every node, for the resolver cache. No filters or paging.
SELECT * FROM nodes_with_telemetry ORDER BY public_key;
-- name: GetNodeHistoryBaseline :one
-- What a new advert is compared with: the node's newest history row that carries
-- a name, and the newest that carries a position, falling back to the nodes row
-- when it has none. A node with no row at all returns no rows.
SELECT
    COALESCE(
        (SELECT h.name FROM node_history h
          WHERE h.node_pubkey = n.public_key AND h.name IS NOT NULL
          ORDER BY h.reported_at DESC LIMIT 1),
        n.name) AS name,
    COALESCE(
        (SELECT h.lat FROM node_history h
          WHERE h.node_pubkey = n.public_key AND h.lat IS NOT NULL
          ORDER BY h.reported_at DESC LIMIT 1),
        n.lat) AS lat,
    COALESCE(
        (SELECT h.lon FROM node_history h
          WHERE h.node_pubkey = n.public_key AND h.lon IS NOT NULL
          ORDER BY h.reported_at DESC LIMIT 1),
        n.lon) AS lon
FROM nodes n
WHERE n.public_key = sqlc.arg(public_key)::text;

-- name: InsertNodeHistory :exec
INSERT INTO node_history (node_pubkey, reported_at, name, lat, lon, battery_mv, temperature_c)
VALUES (
    sqlc.arg(node_pubkey)::text,
    sqlc.arg(reported_at)::timestamptz,
    sqlc.narg(name)::text,
    sqlc.narg(lat)::float8,
    sqlc.narg(lon)::float8,
    sqlc.narg(battery_mv)::int,
    sqlc.narg(temperature_c)::float8
)
ON CONFLICT (node_pubkey, reported_at) DO NOTHING;

-- name: ListNodeHistory :many
-- A node's history, oldest first. since NULL = all of it.
SELECT node_pubkey, reported_at, name, lat, lon, battery_mv, temperature_c
FROM node_history
WHERE node_pubkey = sqlc.arg(node_pubkey)::text
  AND (sqlc.narg(since)::timestamptz IS NULL OR reported_at >= sqlc.narg(since)::timestamptz)
ORDER BY reported_at;

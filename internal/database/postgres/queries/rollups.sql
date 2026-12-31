-- Recompute of the hourly rollups (migration 00001, "Hourly rollups") from the
-- raw rows. Each Recompute* query fills the hours in [@from_hour, @to_hour) and
-- expects them to be empty: delete the hours first, in the same transaction.
-- Both bounds must be whole UTC hours.
--
-- A transmission and all of its observations count in the UTC hour of the
-- transmission's first_seen, the column the retention prune uses.

-- name: DeletePacketStatsHours :exec
DELETE FROM packet_stats_hourly
WHERE hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: DeleteObserverStatsHours :exec
DELETE FROM observer_stats_hourly
WHERE hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: DeleteChannelStatsHours :exec
DELETE FROM channel_stats_hourly
WHERE hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: RecomputePacketStatsHours :exec
-- Every observation belongs to a transmission in the same window, so each group
-- in ob also exists in tx and a LEFT JOIN loses nothing. The row-wise IS NOT
-- DISTINCT FROM matches the NULL scope_name of unscoped transmissions and the
-- NULL hash_size of frames whose path byte cannot be read; the groups are a few
-- hundred to a few thousand rows a day, so the nested loop it forces is not a
-- cost. bytes counts each transmission once.
WITH tx AS (
    SELECT date_trunc('hour', first_seen, 'UTC') AS hour, payload_type, route_type, scope_key(scope_name, scope_match) AS scope_name, hash_size, payload_version,
           count(*) AS n, sum(octet_length(raw_hex))::bigint AS bytes
    FROM transmissions
    WHERE first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    GROUP BY 1, 2, 3, 4, 5, 6
), ob AS (
    SELECT date_trunc('hour', t.first_seen, 'UTC') AS hour, t.payload_type, t.route_type, scope_key(t.scope_name, t.scope_match) AS scope_name, t.hash_size, t.payload_version, count(*) AS n
    FROM observations o
    JOIN transmissions t ON t.id = o.transmission_id
    WHERE t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
    GROUP BY 1, 2, 3, 4, 5, 6
)
INSERT INTO packet_stats_hourly (hour, payload_type, route_type, scope_name, hash_size, payload_version, transmissions, observations, bytes)
SELECT tx.hour, tx.payload_type, tx.route_type, tx.scope_name, tx.hash_size, tx.payload_version, tx.n, COALESCE(ob.n, 0), tx.bytes
FROM tx
LEFT JOIN ob
    ON (ob.hour, ob.payload_type, ob.route_type, ob.scope_name, ob.hash_size, ob.payload_version)
       IS NOT DISTINCT FROM (tx.hour, tx.payload_type, tx.route_type, tx.scope_name, tx.hash_size, tx.payload_version);

-- name: RecomputeObserverStatsHours :exec
-- Observations with no observer (observer_idx NULL) are in the packet totals
-- but in no observer's row.
INSERT INTO observer_stats_hourly (hour, observer_idx, observations,
                                   snr_count, snr_sum, snr_min, snr_max,
                                   rssi_count, rssi_sum, rssi_min, rssi_max,
                                   score_count, score_sum)
SELECT date_trunc('hour', t.first_seen, 'UTC'), o.observer_idx, count(*),
       count(o.snr), sum(o.snr), min(o.snr), max(o.snr),
       count(o.rssi), sum(o.rssi), min(o.rssi), max(o.rssi),
       count(o.score), sum(o.score)
FROM observations o
JOIN transmissions t ON t.id = o.transmission_id
WHERE o.observer_idx IS NOT NULL
  AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2;

-- name: RecomputeChannelStatsHours :exec
INSERT INTO channel_stats_hourly (hour, channel_hash, channel_encrypted, messages)
SELECT date_trunc('hour', first_seen, 'UTC'), channel_hash, channel_encrypted, count(*)
FROM transmissions
WHERE channel_hash IS NOT NULL
  AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
GROUP BY 1, 2, 3;

-- ---------------------------------------------------------------------------
-- The additional rollups (epic 1.7 to 1.13). Hour tables take whole UTC hours
-- like the queries above. Day tables take [@from_hour, @to_hour) too, but both
-- bounds must be UTC midnights; the day of a row is the UTC date of the
-- transmission's first_seen, written (first_seen AT TIME ZONE 'UTC')::date so
-- the session time zone cannot change it.

-- name: DeleteHopStatsHours :exec
DELETE FROM hop_stats_hourly
WHERE hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: RecomputeHopStatsHours :exec
INSERT INTO hop_stats_hourly (hour, payload_type, hop_count, observations, delay_sum_ms, delay_max_ms)
SELECT date_trunc('hour', t.first_seen, 'UTC'), t.payload_type, cardinality(o.hop_prefixes), count(*),
       sum(GREATEST(0, round(extract(epoch FROM (o.timestamp - t.first_seen)) * 1000)))::bigint,
       max(GREATEST(0, round(extract(epoch FROM (o.timestamp - t.first_seen)) * 1000)))::bigint
FROM observations o
JOIN transmissions t ON t.id = o.transmission_id
WHERE t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2, 3;

-- name: DeleteScopeCodeStatsHours :exec
DELETE FROM scope_code_stats_hourly
WHERE hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: RecomputeScopeCodeStatsHours :exec
-- Transport routes only; they are the ones that carry a code.
WITH tx AS (
    SELECT date_trunc('hour', first_seen, 'UTC') AS hour, route_type, code1, code2, scope_key(scope_name, scope_match) AS scope_name, count(*) AS n
    FROM transmissions
    WHERE route_type IN (0, 3)
      AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    GROUP BY 1, 2, 3, 4, 5
), ob AS (
    SELECT date_trunc('hour', t.first_seen, 'UTC') AS hour, t.route_type, t.code1, t.code2, scope_key(t.scope_name, t.scope_match) AS scope_name, count(*) AS n
    FROM observations o
    JOIN transmissions t ON t.id = o.transmission_id
    WHERE t.route_type IN (0, 3)
      AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
    GROUP BY 1, 2, 3, 4, 5
)
INSERT INTO scope_code_stats_hourly (hour, route_type, code1, code2, scope_name, transmissions, observations)
SELECT tx.hour, tx.route_type, tx.code1, tx.code2, tx.scope_name, tx.n, COALESCE(ob.n, 0)
FROM tx
LEFT JOIN ob
    ON (ob.hour, ob.route_type, ob.code1, ob.code2, ob.scope_name) IS NOT DISTINCT FROM (tx.hour, tx.route_type, tx.code1, tx.code2, tx.scope_name);

-- name: DeleteObserverTypeStatsDays :exec
DELETE FROM observer_type_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeObserverTypeStatsDays :exec
INSERT INTO observer_type_stats_daily (day, observer_idx, payload_type, scope_name, direction, observations,
                                       snr_count, snr_sum, snr_min, snr_max, rssi_count, rssi_sum, rssi_min, rssi_max)
SELECT (t.first_seen AT TIME ZONE 'UTC')::date, o.observer_idx, t.payload_type, scope_key(t.scope_name, t.scope_match) AS scope_name, o.direction, count(*),
       count(o.snr), sum(o.snr), min(o.snr), max(o.snr), count(o.rssi), sum(o.rssi), min(o.rssi), max(o.rssi)
FROM observations o
JOIN transmissions t ON t.id = o.transmission_id
WHERE o.observer_idx IS NOT NULL
  AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2, 3, 4, 5;

-- name: DeleteNodeStatsDays :exec
DELETE FROM node_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeNodeStatsDays :exec
-- skew is the advert's own timestamp against our receive time, in seconds; the
-- nested CASE keeps the JSON cast from running on a row that is not a JSON object.
WITH src AS (
    SELECT (first_seen AT TIME ZONE 'UTC')::date AS day, from_pubkey, payload_type, scope_key(scope_name, scope_match) AS scope_name,
           CASE WHEN payload_type = 4 AND decoded_json IS JSON OBJECT THEN
                CASE WHEN jsonb_typeof(decoded_json::jsonb -> 'timestamp') = 'number'
                     THEN floor(extract(epoch FROM first_seen) - (decoded_json::jsonb ->> 'timestamp')::numeric)::bigint
                END
           END AS skew,
           CASE WHEN payload_type = 4 AND decoded_json IS JSON OBJECT
                THEN COALESCE((decoded_json::jsonb -> 'signatureValid') = 'false'::jsonb, false)
                ELSE false
           END AS bad_signature
    FROM transmissions
    WHERE from_pubkey IS NOT NULL
      AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
), tx AS (
    SELECT day, from_pubkey, payload_type, scope_name, count(*) AS n,
           count(skew) AS clock_count, count(*) FILTER (WHERE abs(skew) > 3600) AS clock_off_count,
           sum(skew)::bigint AS skew_sum, min(skew) AS skew_min, max(skew) AS skew_max,
           count(*) FILTER (WHERE bad_signature) AS invalid_signatures
    FROM src
    GROUP BY 1, 2, 3, 4
), ob AS (
    SELECT (t.first_seen AT TIME ZONE 'UTC')::date AS day, t.from_pubkey, t.payload_type, scope_key(t.scope_name, t.scope_match) AS scope_name, count(*) AS n,
           count(o.snr) AS snr_count, sum(o.snr) AS snr_sum, min(o.snr) AS snr_min, max(o.snr) AS snr_max,
           count(o.rssi) AS rssi_count, sum(o.rssi) AS rssi_sum, min(o.rssi) AS rssi_min, max(o.rssi) AS rssi_max
    FROM observations o
    JOIN transmissions t ON t.id = o.transmission_id
    WHERE t.from_pubkey IS NOT NULL
      AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
    GROUP BY 1, 2, 3, 4
)
INSERT INTO node_stats_daily (day, node_pubkey, payload_type, scope_name, transmissions, observations,
                              snr_count, snr_sum, snr_min, snr_max, rssi_count, rssi_sum, rssi_min, rssi_max,
                              clock_count, clock_off_count, clock_skew_sum_s, clock_skew_min_s, clock_skew_max_s,
                              invalid_signatures)
SELECT tx.day, tx.from_pubkey, tx.payload_type, tx.scope_name, tx.n, COALESCE(ob.n, 0),
       COALESCE(ob.snr_count, 0), ob.snr_sum, ob.snr_min, ob.snr_max,
       COALESCE(ob.rssi_count, 0), ob.rssi_sum, ob.rssi_min, ob.rssi_max,
       tx.clock_count, tx.clock_off_count, tx.skew_sum, tx.skew_min, tx.skew_max,
       tx.invalid_signatures
FROM tx
LEFT JOIN ob
    ON (ob.day, ob.from_pubkey, ob.payload_type, ob.scope_name) IS NOT DISTINCT FROM (tx.day, tx.from_pubkey, tx.payload_type, tx.scope_name);

-- name: DeleteObserverHeardDays :exec
DELETE FROM observer_heard_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeObserverHeardDays :exec
-- payload_type 4 is ADVERT, the payload that names its sender.
INSERT INTO observer_heard_daily (day, observer_idx, node_pubkey, adverts)
SELECT (t.first_seen AT TIME ZONE 'UTC')::date, o.observer_idx, t.from_pubkey, count(*)
FROM observations o
JOIN transmissions t ON t.id = o.transmission_id
WHERE t.payload_type = 4 AND t.from_pubkey IS NOT NULL AND o.observer_idx IS NOT NULL
  AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2, 3;

-- name: DeleteRelayStatsDays :exec
DELETE FROM relay_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeRelayStatsDays :exec
-- One count per observation per relay: a node that appears twice in one path
-- counts once. hop_nodes 0 marks an unresolved hop and is skipped.
INSERT INTO relay_stats_daily (day, node_pubkey, payload_type, scope_name, observations)
SELECT (t.first_seen AT TIME ZONE 'UTC')::date, n.public_key, t.payload_type, scope_key(t.scope_name, t.scope_match) AS scope_name, count(*)
FROM observations o
JOIN transmissions t ON t.id = o.transmission_id
CROSS JOIN LATERAL (SELECT DISTINCT h FROM unnest(o.hop_nodes) AS u(h) WHERE h <> 0) AS r(node_id)
JOIN nodes n ON n.id = r.node_id
WHERE t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2, 3, 4;

-- name: DeleteObserverMetricsHours :exec
DELETE FROM observer_metrics_hourly
WHERE hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: RecomputeObserverMetricsHours :exec
-- By the sample's own timestamp, not a transmission's. Counters keep the first
-- and last value of the hour among the samples that carry them.
INSERT INTO observer_metrics_hourly (
    hour, observer_id, samples,
    noise_floor_count, noise_floor_sum, noise_floor_min, noise_floor_max,
    battery_mv_count, battery_mv_sum, battery_mv_min, battery_mv_max,
    tx_air_first, tx_air_last, rx_air_first, rx_air_last,
    recv_errors_first, recv_errors_last, packets_sent_first, packets_sent_last,
    packets_recv_first, packets_recv_last)
SELECT date_trunc('hour', timestamp, 'UTC'), observer_id, count(*),
       count(noise_floor), sum(noise_floor), min(noise_floor), max(noise_floor),
       count(battery_mv), sum(battery_mv), min(battery_mv), max(battery_mv),
       (array_agg(tx_air_secs ORDER BY timestamp) FILTER (WHERE tx_air_secs IS NOT NULL))[1],
       (array_agg(tx_air_secs ORDER BY timestamp DESC) FILTER (WHERE tx_air_secs IS NOT NULL))[1],
       (array_agg(rx_air_secs ORDER BY timestamp) FILTER (WHERE rx_air_secs IS NOT NULL))[1],
       (array_agg(rx_air_secs ORDER BY timestamp DESC) FILTER (WHERE rx_air_secs IS NOT NULL))[1],
       (array_agg(recv_errors ORDER BY timestamp) FILTER (WHERE recv_errors IS NOT NULL))[1],
       (array_agg(recv_errors ORDER BY timestamp DESC) FILTER (WHERE recv_errors IS NOT NULL))[1],
       (array_agg(packets_sent ORDER BY timestamp) FILTER (WHERE packets_sent IS NOT NULL))[1],
       (array_agg(packets_sent ORDER BY timestamp DESC) FILTER (WHERE packets_sent IS NOT NULL))[1],
       (array_agg(packets_recv ORDER BY timestamp) FILTER (WHERE packets_recv IS NOT NULL))[1],
       (array_agg(packets_recv ORDER BY timestamp DESC) FILTER (WHERE packets_recv IS NOT NULL))[1]
FROM observer_metrics
WHERE timestamp >= @from_hour::timestamptz AND timestamp < @to_hour::timestamptz
GROUP BY 1, 2;

-- name: DeleteStoredForeignHeardHours :exec
-- Only the rows this job owns; 'dropped' rows belong to the ingestor.
DELETE FROM foreign_heard_hourly
WHERE source = 'stored' AND hour >= @from_hour::timestamptz AND hour < @to_hour::timestamptz;

-- name: RecomputeForeignHeardHours :exec
-- A node is foreign when it has a position other than (0, 0) and lies farther
-- than @buffer_m metres from every 'home' region, the rule of geofilter.PassesFilter.
-- Nothing is foreign while no home region is loaded. The position is the node's
-- current one. payload_type 4 is ADVERT.
WITH foreign_nodes AS (
    SELECT n.public_key
    FROM nodes n
    WHERE EXISTS (SELECT 1 FROM regions WHERE kind = 'home')
      AND n.geom IS NOT NULL
      AND NOT (n.lat = 0 AND n.lon = 0)
      AND NOT EXISTS (SELECT 1 FROM regions r WHERE r.kind = 'home' AND ST_DWithin(r.boundary, n.geom, @buffer_m::float8))
)
INSERT INTO foreign_heard_hourly (hour, node_pubkey, observer_idx, source, adverts,
                                  snr_count, snr_sum, snr_max, rssi_count, rssi_sum, rssi_max)
SELECT date_trunc('hour', t.first_seen, 'UTC'), t.from_pubkey, o.observer_idx, 'stored', count(*),
       count(o.snr), sum(o.snr), max(o.snr), count(o.rssi), sum(o.rssi), max(o.rssi)
FROM transmissions t
JOIN foreign_nodes f ON f.public_key = t.from_pubkey
JOIN observations o ON o.transmission_id = t.id
WHERE t.payload_type = 4 AND o.observer_idx IS NOT NULL
  AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2, 3;

-- name: UpsertNodeRegions :exec
-- The regions in which a node's adverts were heard, by observer IATA, for the
-- window. It only widens a row (earliest first_seen, latest last_seen) and
-- carries no count, so overlapping windows and repeated runs change nothing.
INSERT INTO node_regions (node_pubkey, iata, first_seen, last_seen)
SELECT t.from_pubkey, obs.iata, min(t.first_seen), max(t.first_seen)
FROM transmissions t
JOIN observations o ON o.transmission_id = t.id
JOIN observers obs ON obs.id = o.observer_idx
WHERE t.payload_type = 4 AND t.from_pubkey IS NOT NULL AND obs.iata IS NOT NULL
  AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
GROUP BY 1, 2
ON CONFLICT (node_pubkey, iata) DO UPDATE SET
    first_seen = LEAST(node_regions.first_seen, EXCLUDED.first_seen),
    last_seen  = GREATEST(node_regions.last_seen, EXCLUDED.last_seen);

-- name: DeleteNetworkNodesDay :exec
DELETE FROM network_nodes_daily WHERE day = @day::date;

-- name: SnapshotNetworkNodesDay :exec
INSERT INTO network_nodes_daily (day, role, active_nodes, all_nodes, active_window_secs)
SELECT @day::date, COALESCE(NULLIF(role, ''), 'unknown'),
       count(*) FILTER (WHERE last_seen > @active_since::timestamptz), count(*), @active_window_secs::int
FROM nodes
GROUP BY 2;

-- name: DeleteNetworkRegionNodesDay :exec
DELETE FROM network_region_nodes_daily WHERE day = @day::date;

-- name: SnapshotNetworkRegionNodesDay :exec
INSERT INTO network_region_nodes_daily (day, iata, role, active_nodes, active_window_secs)
SELECT @day::date, nr.iata, COALESCE(NULLIF(n.role, ''), 'unknown'),
       count(*) FILTER (WHERE nr.last_seen > @active_since::timestamptz), @active_window_secs::int
FROM node_regions nr
JOIN nodes n ON n.public_key = nr.node_pubkey
GROUP BY 2, 3;

-- name: FirstRealNetworkSnapshotDay :one
-- The first day the job took a snapshot itself. No row when there is none.
SELECT day FROM network_nodes_daily WHERE NOT estimated ORDER BY day LIMIT 1;

-- name: BackfillNetworkNodesDays :exec
-- Estimates the network size for the days before to_day on which an ADVERT was
-- heard and that have no network_nodes_daily row. A node is in the network on a day when it was first
-- seen on or before it and not removed on or before it; it is active when an
-- ADVERT of it was heard on a day inside the window ending that day.
WITH missing AS (
    SELECT node_stats_daily.day, node_stats_daily.day::timestamp - (@active_window_secs::int || ' seconds')::interval AS window_start
    FROM node_stats_daily
    WHERE node_stats_daily.payload_type = 4 AND node_stats_daily.day < @to_day::date
      AND NOT EXISTS (SELECT 1 FROM network_nodes_daily n WHERE n.day = node_stats_daily.day)
    GROUP BY node_stats_daily.day
), members AS (
    SELECT public_key, COALESCE(NULLIF(role, ''), 'unknown') AS role, first_seen, NULL::timestamptz AS removed_at FROM nodes
    UNION ALL
    SELECT public_key, COALESCE(NULLIF(role, ''), 'unknown'), first_seen, removed_at FROM removed_nodes
), present AS (
    SELECT DISTINCT ON (m_day.day, m.public_key) m_day.day, m_day.window_start, m.public_key, m.role
    FROM missing m_day
    JOIN members m
      ON (m.first_seen AT TIME ZONE 'UTC')::date <= m_day.day
     AND (m.removed_at IS NULL OR (m.removed_at AT TIME ZONE 'UTC')::date > m_day.day)
    ORDER BY m_day.day, m.public_key, m.first_seen DESC
), heard AS (
    SELECT DISTINCT day, node_pubkey FROM node_stats_daily WHERE payload_type = 4
), active AS (
    SELECT DISTINCT p.day, p.public_key
    FROM present p
    JOIN heard h
      ON h.node_pubkey = p.public_key AND h.day <= p.day
     AND h.day::timestamp > p.window_start
)
INSERT INTO network_nodes_daily (day, role, active_nodes, all_nodes, active_window_secs, estimated)
SELECT p.day, p.role, count(a.public_key), count(*), @active_window_secs::int, true
FROM present p
LEFT JOIN active a ON a.day = p.day AND a.public_key = p.public_key
GROUP BY p.day, p.role;

-- name: BackfillNetworkRegionNodesDays :exec
-- The same estimate per region, for the days with no network_region_nodes_daily row: a node is active in a region when an observer
-- with that IATA heard an ADVERT of it on a day inside the window. Only
-- combinations with at least one active node get a row.
WITH missing AS (
    SELECT node_stats_daily.day, node_stats_daily.day::timestamp - (@active_window_secs::int || ' seconds')::interval AS window_start
    FROM node_stats_daily
    WHERE node_stats_daily.payload_type = 4 AND node_stats_daily.day < @to_day::date
      AND NOT EXISTS (SELECT 1 FROM network_region_nodes_daily n WHERE n.day = node_stats_daily.day)
    GROUP BY node_stats_daily.day
), members AS (
    SELECT public_key, COALESCE(NULLIF(role, ''), 'unknown') AS role, first_seen, NULL::timestamptz AS removed_at FROM nodes
    UNION ALL
    SELECT public_key, COALESCE(NULLIF(role, ''), 'unknown'), first_seen, removed_at FROM removed_nodes
), present AS (
    SELECT DISTINCT ON (m_day.day, m.public_key) m_day.day, m_day.window_start, m.public_key, m.role
    FROM missing m_day
    JOIN members m
      ON (m.first_seen AT TIME ZONE 'UTC')::date <= m_day.day
     AND (m.removed_at IS NULL OR (m.removed_at AT TIME ZONE 'UTC')::date > m_day.day)
    ORDER BY m_day.day, m.public_key, m.first_seen DESC
), heard AS (
    SELECT DISTINCT h.day, h.node_pubkey, o.iata
    FROM observer_heard_daily h
    JOIN observers o ON o.id = h.observer_idx
    WHERE o.iata IS NOT NULL
)
INSERT INTO network_region_nodes_daily (day, iata, role, active_nodes, active_window_secs, estimated)
SELECT p.day, h.iata, p.role, count(DISTINCT p.public_key), @active_window_secs::int, true
FROM present p
JOIN heard h
  ON h.node_pubkey = p.public_key AND h.day <= p.day
 AND h.day::timestamp > p.window_start
GROUP BY p.day, h.iata, p.role;

-- name: DeleteScopeMatchDays :exec
DELETE FROM scope_match_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: SnapshotScopeMatchDays :exec
INSERT INTO scope_match_daily (day, unique_matches, explicit_over_derived, ambiguous, none_matches)
SELECT (first_seen AT TIME ZONE 'UTC')::date,
       count(*) FILTER (WHERE scope_match = 'unique'),
       count(*) FILTER (WHERE scope_match = 'explicit-over-derived'),
       count(*) FILTER (WHERE scope_match = 'ambiguous'),
       count(*) FILTER (WHERE scope_match = 'none')
FROM transmissions
WHERE scope_match IS NOT NULL
  AND first_seen >= @from_day::date AND first_seen < @to_day::date
GROUP BY 1;

-- name: DeleteTraceStatsDays :exec
DELETE FROM trace_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeTraceStatsDays :exec
-- payload_type 9 is TRACE. A trace is its tag and route; the copy with the most
-- SNR values is the one counted. flags & 3 is the exponent of the hash size.
WITH t AS (
    SELECT id, (first_seen AT TIME ZONE 'UTC')::date AS day, j
    FROM (
        SELECT id, first_seen, CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
        FROM transmissions
        WHERE payload_type = 9
          AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    ) x
), tr AS (
    SELECT id, day, round((j ->> 'tag')::numeric)::bigint AS tag,
           lower(j ->> 'pathData') AS path,
           1 << (round((j ->> 'traceFlags')::numeric)::int & 3) AS hash_bytes,
           CASE WHEN jsonb_typeof(j -> 'snrValues') = 'array' THEN jsonb_array_length(j -> 'snrValues') ELSE 0 END AS done
    FROM t
    WHERE jsonb_typeof(j -> 'tag') = 'number' AND jsonb_typeof(j -> 'pathData') = 'string'
      AND jsonb_typeof(j -> 'traceFlags') = 'number' AND (j ->> 'pathData') ~ '^[0-9a-fA-F]+$'
), best AS (
    SELECT DISTINCT ON (day, tag, path) day, hash_bytes, length(path) / (2 * hash_bytes) AS route_hops, done
    FROM tr
    WHERE length(path) % (2 * hash_bytes) = 0
    ORDER BY day, tag, path, done DESC, id
)
INSERT INTO trace_stats_daily (day, hash_bytes, route_hops, hops_completed, traces)
SELECT day, hash_bytes, route_hops, least(done, route_hops), count(*)
FROM best
WHERE route_hops > 0
GROUP BY 1, 2, 3, 4;

-- name: DeleteNodeChanges :exec
DELETE FROM node_changes_daily;

-- name: RecomputeNodeChanges :exec
INSERT INTO node_changes_daily (day, role, added, removed)
SELECT day, role, sum(added)::int, sum(removed)::int
FROM (
    SELECT (first_seen AT TIME ZONE 'UTC')::date AS day, COALESCE(NULLIF(role, ''), 'unknown') AS role, 1 AS added, 0 AS removed
    FROM nodes
    UNION ALL
    SELECT (first_seen AT TIME ZONE 'UTC')::date, COALESCE(NULLIF(role, ''), 'unknown'), 1, 0
    FROM removed_nodes
    UNION ALL
    SELECT (removed_at AT TIME ZONE 'UTC')::date, COALESCE(NULLIF(role, ''), 'unknown'), 0, 1
    FROM removed_nodes
) c
GROUP BY 1, 2;

-- name: DeleteDiscoveryStatsDays :exec
DELETE FROM discovery_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeDiscoveryStatsDays :exec
-- payload_type 11 is CONTROL. A control payload with no subtype is kept as 'NONE'.
-- A response key of 64 hex characters is a full key. A shorter one is a prefix:
-- it becomes the key of the one node it matches, and stays as sent when no node
-- or several nodes match.
WITH ctl AS (
    SELECT id, (first_seen AT TIME ZONE 'UTC')::date AS day, j
    FROM (
        SELECT id, first_seen, CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
        FROM transmissions
        WHERE payload_type = 11
          AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    ) x
), fields AS (
    SELECT id, day,
           COALESCE(NULLIF(j ->> 'ctrlSubtype', ''), 'NONE') AS subtype,
           lower(NULLIF(j ->> 'ctrlPubKey', '')) AS pk,
           CASE WHEN jsonb_typeof(j -> 'ctrlNodeType') = 'number' THEN round((j ->> 'ctrlNodeType')::numeric)::int END AS node_type,
           CASE WHEN jsonb_typeof(j -> 'ctrlSNR') = 'number' THEN round((j ->> 'ctrlSNR')::numeric)::bigint END AS snr
    FROM ctl
), keys AS MATERIALIZED (
    SELECT k.pk,
           CASE WHEN length(k.pk) = 64 THEN k.pk
                ELSE COALESCE((SELECT CASE WHEN count(*) = 1 THEN min(n.public_key) END
                                 FROM nodes n WHERE starts_with(n.public_key, k.pk)), k.pk)
           END AS node_pubkey
    FROM (SELECT DISTINCT pk FROM fields WHERE pk IS NOT NULL) k
), seen AS (
    SELECT o.transmission_id, count(*) AS n
    FROM observations o
    JOIN fields f ON f.id = o.transmission_id
    GROUP BY 1
)
INSERT INTO discovery_stats_daily (day, subtype, node_pubkey, node_type, transmissions, observations,
                                   ctrl_snr_x4_count, ctrl_snr_x4_sum, ctrl_snr_x4_min, ctrl_snr_x4_max)
SELECT f.day, f.subtype, k.node_pubkey, f.node_type, count(*), COALESCE(sum(seen.n), 0)::bigint,
       count(f.snr), sum(f.snr)::bigint, min(f.snr)::int, max(f.snr)::int
FROM fields f
LEFT JOIN keys k ON k.pk = f.pk
LEFT JOIN seen ON seen.transmission_id = f.id
GROUP BY 1, 2, 3, 4;

-- name: DeleteDiscoveryScansDays :exec
DELETE FROM discovery_scans_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeDiscoveryScansDays :exec
-- A scan is the REQs and RESPs that share a tag on one UTC day. Fields that the
-- REQs of a scan disagree on stay NULL. requester_observer_idx is the observer
-- that reported the REQ as its own transmission, when there is exactly one.
WITH ctl AS (
    SELECT id, (first_seen AT TIME ZONE 'UTC')::date AS day, j
    FROM (
        SELECT id, first_seen, CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
        FROM transmissions
        WHERE payload_type = 11
          AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    ) x
), fields AS (
    SELECT id, day, j ->> 'ctrlSubtype' AS subtype,
           CASE WHEN jsonb_typeof(j -> 'ctrlTag') = 'number' THEN round((j ->> 'ctrlTag')::numeric)::bigint END AS tag,
           CASE WHEN jsonb_typeof(j -> 'ctrlFilter') = 'number' THEN round((j ->> 'ctrlFilter')::numeric)::int END AS filter,
           CASE WHEN jsonb_typeof(j -> 'ctrlSince') = 'number' THEN round((j ->> 'ctrlSince')::numeric)::bigint END AS since,
           CASE WHEN jsonb_typeof(j -> 'ctrlFlags') = 'string' AND (j ->> 'ctrlFlags') ~ '^[0-9a-fA-F]{2}$'
                THEN ((('x' || (j ->> 'ctrlFlags'))::bit(8)::int) & 1) = 1 END AS prefix_only
    FROM ctl
), scans AS (
    SELECT day, tag FROM fields
    WHERE tag BETWEEN 0 AND 4294967295 AND subtype IN ('DISCOVER_REQ', 'DISCOVER_RESP')
    GROUP BY 1, 2
), reqs AS (
    SELECT day, tag, count(*) AS requests,
           CASE WHEN count(DISTINCT filter) = 1 THEN min(filter) END AS filter,
           CASE WHEN count(DISTINCT prefix_only) = 1 THEN bool_and(prefix_only) END AS prefix_only,
           CASE WHEN count(DISTINCT since) = 1 THEN min(since) END AS since
    FROM fields WHERE subtype = 'DISCOVER_REQ' AND tag BETWEEN 0 AND 4294967295
    GROUP BY 1, 2
), heard AS (
    SELECT f.day, f.tag, count(DISTINCT o.observer_idx) AS observers_heard,
           CASE WHEN count(DISTINCT o.observer_idx) FILTER (WHERE o.direction = 'tx') = 1
                THEN min(o.observer_idx) FILTER (WHERE o.direction = 'tx') END AS requester
    FROM fields f
    JOIN observations o ON o.transmission_id = f.id
    WHERE f.subtype = 'DISCOVER_REQ' AND f.tag BETWEEN 0 AND 4294967295
    GROUP BY 1, 2
), resps AS (
    SELECT day, tag, count(*) AS responses
    FROM fields WHERE subtype = 'DISCOVER_RESP' AND tag BETWEEN 0 AND 4294967295
    GROUP BY 1, 2
)
INSERT INTO discovery_scans_daily (day, tag, requests, observers_heard, filter, prefix_only, since, requester_observer_idx, responses)
SELECT s.day, s.tag, COALESCE(r.requests, 0), COALESCE(h.observers_heard, 0)::int,
       r.filter, r.prefix_only, r.since, h.requester, COALESCE(p.responses, 0)
FROM scans s
LEFT JOIN reqs r ON r.day = s.day AND r.tag = s.tag
LEFT JOIN heard h ON h.day = s.day AND h.tag = s.tag
LEFT JOIN resps p ON p.day = s.day AND p.tag = s.tag;

-- name: DeleteDiscoveryRespondersDays :exec
DELETE FROM discovery_responders_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeDiscoveryRespondersDays :exec
-- Keys resolve as in RecomputeDiscoveryStatsDays.
WITH ctl AS (
    SELECT id, (first_seen AT TIME ZONE 'UTC')::date AS day, j
    FROM (
        SELECT id, first_seen, CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
        FROM transmissions
        WHERE payload_type = 11
          AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    ) x
), resp AS (
    SELECT day,
           round((j ->> 'ctrlTag')::numeric)::bigint AS tag,
           lower(NULLIF(j ->> 'ctrlPubKey', '')) AS pk,
           CASE WHEN jsonb_typeof(j -> 'ctrlNodeType') = 'number' THEN round((j ->> 'ctrlNodeType')::numeric)::int END AS node_type,
           CASE WHEN jsonb_typeof(j -> 'ctrlSNR') = 'number' THEN round((j ->> 'ctrlSNR')::numeric)::bigint END AS snr
    FROM ctl
    WHERE j ->> 'ctrlSubtype' = 'DISCOVER_RESP'
      AND jsonb_typeof(j -> 'ctrlTag') = 'number'
      AND (j ->> 'ctrlTag')::numeric BETWEEN 0 AND 4294967295
), keys AS MATERIALIZED (
    SELECT k.pk,
           CASE WHEN length(k.pk) = 64 THEN k.pk
                ELSE COALESCE((SELECT CASE WHEN count(*) = 1 THEN min(n.public_key) END
                                 FROM nodes n WHERE starts_with(n.public_key, k.pk)), k.pk)
           END AS node_pubkey
    FROM (SELECT DISTINCT pk FROM resp WHERE pk IS NOT NULL) k
)
INSERT INTO discovery_responders_daily (day, tag, node_pubkey, node_type, responses,
                                        snr_x4_count, snr_x4_sum, snr_x4_min, snr_x4_max)
SELECT r.day, r.tag, k.node_pubkey, r.node_type, count(*),
       count(r.snr), sum(r.snr)::bigint, min(r.snr)::int, max(r.snr)::int
FROM resp r
LEFT JOIN keys k ON k.pk = r.pk
GROUP BY 1, 2, 3, 4;

-- name: UpsertChannels :exec
-- GRP_TXT (5) and GRP_DATA (6) that were decrypted name their channel next to
-- the one-byte hash. Widens first_seen and last_seen only.
WITH grp AS (
    SELECT first_seen,
           CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
    FROM transmissions
    WHERE payload_type IN (5, 6)
      AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
), named AS (
    SELECT first_seen,
           CASE WHEN jsonb_typeof(j -> 'channelHashHex') = 'string' THEN upper(j ->> 'channelHashHex') END AS hash_hex,
           CASE WHEN jsonb_typeof(j -> 'channel') = 'string' THEN j ->> 'channel' END AS name
    FROM grp
)
INSERT INTO channels (hash_hex, name, first_seen, last_seen)
SELECT hash_hex, name, min(first_seen), max(first_seen)
FROM named
WHERE hash_hex <> '' AND name <> ''
GROUP BY 1, 2
ON CONFLICT (hash_hex, name) DO UPDATE SET
    first_seen = LEAST(channels.first_seen, EXCLUDED.first_seen),
    last_seen  = GREATEST(channels.last_seen, EXCLUDED.last_seen);

-- name: DeleteNodePairStatsDays :exec
DELETE FROM node_pair_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeNodePairStatsDays :exec
-- REQ (0), RESPONSE (1), TXT_MSG (2) and PATH (8) carry srcHash and destHash;
-- ANON_REQ (7) carries destHash and the sender's full key, which older packets
-- named ephemeralPubKey. A packet whose fields are not hex of the right length is
-- not counted.
WITH t AS (
    SELECT (first_seen AT TIME ZONE 'UTC')::date AS day, payload_type,
           CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
    FROM transmissions
    WHERE payload_type IN (0, 1, 2, 7, 8)
      AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
), p AS (
    SELECT day, payload_type,
           CASE WHEN payload_type <> 7 THEN lower(j ->> 'srcHash') END AS src_hash,
           CASE WHEN payload_type = 7 THEN lower(COALESCE(j ->> 'srcPubKey', j ->> 'ephemeralPubKey')) END AS src_pubkey,
           lower(j ->> 'destHash') AS dest_hash
    FROM t
)
INSERT INTO node_pair_stats_daily (day, payload_type, src_hash, src_pubkey, dest_hash, transmissions)
SELECT day, payload_type, src_hash, src_pubkey, dest_hash, count(*)
FROM p
WHERE dest_hash ~ '^[0-9a-f]{2}$'
  AND (src_hash ~ '^[0-9a-f]{2}$' OR src_pubkey ~ '^[0-9a-f]{64}$')
GROUP BY 1, 2, 3, 4, 5;

-- name: DeleteChannelSendersDays :exec
DELETE FROM channel_senders_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeChannelSendersDays :exec
-- payload_type 5 is GRP_TXT. Only a decrypted message names its sender.
WITH t AS (
    SELECT (first_seen AT TIME ZONE 'UTC')::date AS day,
           CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
    FROM transmissions
    WHERE payload_type = 5
      AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
), m AS (
    SELECT day,
           CASE WHEN jsonb_typeof(j -> 'channelHashHex') = 'string' THEN upper(j ->> 'channelHashHex') END AS channel_hash,
           CASE WHEN jsonb_typeof(j -> 'sender') = 'string' THEN j ->> 'sender' END AS sender
    FROM t
)
INSERT INTO channel_senders_daily (day, channel_hash, sender, messages)
SELECT day, channel_hash, sender, count(*)
FROM m
WHERE channel_hash ~ '^[0-9A-F]{2}$' AND sender <> ''
GROUP BY 1, 2, 3;

-- name: DeleteAckStatsDays :exec
DELETE FROM ack_stats_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeAckStatsDays :exec
-- ACK (3) names its length and attempt directly; MULTIPART (10) carries an inner
-- ACK, counted when it has a length.
WITH t AS (
    SELECT (first_seen AT TIME ZONE 'UTC')::date AS day, payload_type,
           CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
    FROM transmissions
    WHERE payload_type IN (3, 10)
      AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
), a AS (
    SELECT day, payload_type,
           CASE WHEN payload_type = 3 THEN j -> 'ackLen' ELSE j -> 'innerAckLen' END AS len_v,
           CASE WHEN payload_type = 3 THEN j -> 'ackAttempt' ELSE j -> 'innerAckAttempt' END AS attempt_v
    FROM t
)
INSERT INTO ack_stats_daily (day, payload_type, ack_len, attempt, acks)
SELECT day, payload_type,
       round((len_v #>> '{}')::numeric)::int,
       CASE WHEN jsonb_typeof(attempt_v) = 'number' THEN round((attempt_v #>> '{}')::numeric)::int END,
       count(*)
FROM a
WHERE jsonb_typeof(len_v) = 'number'
GROUP BY 1, 2, 3, 4;

-- name: DeleteDecodeErrorsDays :exec
DELETE FROM decode_errors_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeDecodeErrorsDays :exec
WITH t AS (
    SELECT (first_seen AT TIME ZONE 'UTC')::date AS day, payload_type,
           CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
    FROM transmissions
    WHERE first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
), e AS (
    SELECT day, payload_type,
           CASE WHEN jsonb_typeof(j -> 'error') = 'string' THEN left(j ->> 'error', 200) END AS error
    FROM t
)
INSERT INTO decode_errors_daily (day, payload_type, error, packets)
SELECT day, payload_type, error, count(*)
FROM e
WHERE error <> ''
GROUP BY 1, 2, 3;

-- name: DeleteNeighborLinksDays :exec
DELETE FROM neighbor_links_daily
WHERE day >= @from_day::date AND day < @to_day::date;

-- name: RecomputeNeighborLinksDays :exec
-- The five link kinds, the route rules and what SNR and RSSI mean are on the
-- table. Observation kinds read the observations of the day's transmissions; the
-- trace kind reads each trace once, from the copy that came back with the most SNR
-- values. A hop prefix names a node when exactly one repeater or room, not counting
-- the other end, starts with it; prefixes up to 16 characters and full keys are looked up, which covers the
-- longest hash a TRACE can carry. A hop that is not whole bytes of hex is no hop.
-- TRACE is left out of the observation kinds: its path bytes are SNR values.
WITH src AS (
    SELECT (t.first_seen AT TIME ZONE 'UTC')::date AS day, t.id AS transmission_id, t.route_type, t.payload_type,
           lower(ob.pubkey) AS observer, o.snr, o.rssi, o.timestamp, o.hop_prefixes,
           lower(COALESCE(t.from_pubkey,
               CASE WHEN t.decoded_json IS JSON OBJECT THEN
                   CASE t.payload_type
                       WHEN 4 THEN t.decoded_json::jsonb ->> 'pubKey'
                       WHEN 7 THEN COALESCE(t.decoded_json::jsonb ->> 'srcPubKey', t.decoded_json::jsonb ->> 'ephemeralPubKey')
                   END
               END)) AS originator
    FROM observations o
    JOIN transmissions t ON t.id = o.transmission_id
    JOIN observers ob ON ob.id = o.observer_idx
    WHERE t.payload_type <> 9 AND o.direction IS DISTINCT FROM 'tx'
      AND t.first_seen >= @from_hour::timestamptz AND t.first_seen < @to_hour::timestamptz
), trace_src AS (
    SELECT id, first_seen, (first_seen AT TIME ZONE 'UTC')::date AS day, j
    FROM (
        SELECT id, first_seen, CASE WHEN decoded_json IS JSON OBJECT THEN decoded_json::jsonb END AS j
        FROM transmissions
        WHERE payload_type = 9
          AND first_seen >= @from_hour::timestamptz AND first_seen < @to_hour::timestamptz
    ) x
), trace AS (
    SELECT id, first_seen, day, round((j ->> 'tag')::numeric)::bigint AS tag,
           lower(j ->> 'pathData') AS path,
           1 << (round((j ->> 'traceFlags')::numeric)::int & 3) AS hash_bytes,
           CASE WHEN jsonb_typeof(j -> 'snrValues') = 'array' THEN j -> 'snrValues' ELSE '[]'::jsonb END AS snrs
    FROM trace_src
    WHERE jsonb_typeof(j -> 'tag') = 'number' AND jsonb_typeof(j -> 'pathData') = 'string'
      AND jsonb_typeof(j -> 'traceFlags') = 'number' AND (j ->> 'pathData') ~ '^[0-9a-fA-F]+$'
), best AS (
    SELECT DISTINCT ON (day, tag, path) id, first_seen, day, path, hash_bytes, snrs
    FROM trace
    WHERE length(path) % (2 * hash_bytes) = 0
    ORDER BY day, tag, path, jsonb_array_length(snrs) DESC, id
), ends AS (
    SELECT day, 'zero_hop'::text AS kind, transmission_id, originator AS sender, observer AS receiver,
           NULL::text AS sender_prefix, NULL::text AS receiver_prefix, snr, rssi, timestamp, observer
    FROM src
    WHERE cardinality(hop_prefixes) = 0
      AND ((payload_type = 4 AND route_type IN (0, 1, 2, 3)) OR (payload_type = 7 AND route_type IN (0, 1)))
      AND (length(originator) = 64 AND originator ~ '^[0-9a-f]+$') AND (length(observer) = 64 AND observer ~ '^[0-9a-f]+$') AND originator <> observer
    UNION ALL
    SELECT day, 'first_hop', transmission_id, originator, NULL, NULL, hop_prefixes[1],
           NULL::float8, NULL::float8, timestamp, observer
    FROM src
    WHERE cardinality(hop_prefixes) > 0 AND route_type IN (0, 1) AND payload_type IN (4, 7)
      AND (length(originator) = 64 AND originator ~ '^[0-9a-f]+$')
      AND (length(hop_prefixes[1]) BETWEEN 2 AND 64 AND length(hop_prefixes[1]) % 2 = 0 AND hop_prefixes[1] ~ '^[0-9a-f]+$')
    UNION ALL
    SELECT s.day, 'mid_hop', s.transmission_id, NULL, NULL, s.hop_prefixes[h.i], s.hop_prefixes[h.i + 1],
           NULL::float8, NULL::float8, s.timestamp, s.observer
    FROM src s
    CROSS JOIN LATERAL generate_series(1, cardinality(s.hop_prefixes) - 1) AS h(i)
    WHERE s.route_type IN (0, 1)
      AND (length(s.hop_prefixes[h.i]) BETWEEN 2 AND 64 AND length(s.hop_prefixes[h.i]) % 2 = 0 AND s.hop_prefixes[h.i] ~ '^[0-9a-f]+$') AND (length(s.hop_prefixes[h.i + 1]) BETWEEN 2 AND 64 AND length(s.hop_prefixes[h.i + 1]) % 2 = 0 AND s.hop_prefixes[h.i + 1] ~ '^[0-9a-f]+$')
    UNION ALL
    SELECT day, 'last_hop', transmission_id, NULL, observer, hop_prefixes[cardinality(hop_prefixes)], NULL,
           snr, rssi, timestamp, observer
    FROM src
    WHERE cardinality(hop_prefixes) > 0 AND route_type IN (0, 1)
      AND (length(observer) = 64 AND observer ~ '^[0-9a-f]+$')
      AND (length(hop_prefixes[cardinality(hop_prefixes)]) BETWEEN 2 AND 64 AND length(hop_prefixes[cardinality(hop_prefixes)]) % 2 = 0 AND hop_prefixes[cardinality(hop_prefixes)] ~ '^[0-9a-f]+$')
    UNION ALL
    SELECT b.day, 'trace_hop', b.id, NULL, NULL,
           substr(b.path, ((s.ord - 2) * 2 * b.hash_bytes + 1)::int, 2 * b.hash_bytes),
           substr(b.path, ((s.ord - 1) * 2 * b.hash_bytes + 1)::int, 2 * b.hash_bytes),
           s.snr, NULL::float8, b.first_seen, NULL::text
    FROM best b
    CROSS JOIN LATERAL (
        SELECT e.ord, CASE WHEN jsonb_typeof(e.v) = 'number' THEN (e.v #>> '{}')::float8 END AS snr
        FROM jsonb_array_elements(b.snrs) WITH ORDINALITY AS e(v, ord)
    ) s
    WHERE s.snr IS NOT NULL AND s.ord > 1 AND s.ord * 2 * b.hash_bytes <= length(b.path)
), grouped AS (
    SELECT day, kind, sender, receiver, sender_prefix, receiver_prefix,
           count(DISTINCT transmission_id) AS transmissions, count(*) AS observations,
           count(snr) AS snr_count, sum(snr) AS snr_sum, min(snr) AS snr_min, max(snr) AS snr_max,
           count(rssi) AS rssi_count, sum(rssi) AS rssi_sum, min(rssi) AS rssi_min, max(rssi) AS rssi_max,
           min(timestamp) AS first_seen, max(timestamp) AS last_seen,
           COALESCE(array_agg(DISTINCT observer ORDER BY observer) FILTER (WHERE (length(observer) = 64 AND observer ~ '^[0-9a-f]+$')), '{}'::text[]) AS observers
    FROM ends
    GROUP BY 1, 2, 3, 4, 5, 6
), named AS (
    SELECT p.prefix,
           COALESCE(array_agg(n.public_key ORDER BY n.public_key) FILTER (WHERE n.public_key IS NOT NULL), '{}'::text[]) AS keys
    FROM (
        SELECT sender_prefix AS prefix FROM grouped WHERE sender_prefix IS NOT NULL
        UNION
        SELECT receiver_prefix FROM grouped WHERE receiver_prefix IS NOT NULL
    ) p
    LEFT JOIN nodes n ON n.role IN ('repeater', 'room') AND (length(p.prefix) <= 16 OR length(p.prefix) = 64)
                     AND starts_with(n.public_key, p.prefix)
    GROUP BY p.prefix
), matched AS (
    SELECT g.*,
           COALESCE(s.keys, '{}'::text[]) AS sender_keys, COALESCE(r.keys, '{}'::text[]) AS receiver_keys,
           CASE WHEN cardinality(s.keys) = 1 THEN s.keys[1] END AS sender_only,
           CASE WHEN cardinality(r.keys) = 1 THEN r.keys[1] END AS receiver_only
    FROM grouped g
    LEFT JOIN named s ON s.prefix = g.sender_prefix
    LEFT JOIN named r ON r.prefix = g.receiver_prefix
), others AS (
    SELECT m.*,
           array_remove(m.sender_keys, COALESCE(m.receiver, m.receiver_only)) AS sender_left,
           array_remove(m.receiver_keys, COALESCE(m.sender, m.sender_only)) AS receiver_left
    FROM matched m
), resolved AS (
    SELECT o.*,
           COALESCE(o.sender, CASE WHEN cardinality(o.sender_left) = 1 THEN o.sender_left[1] END) AS sender_key,
           COALESCE(o.receiver, CASE WHEN cardinality(o.receiver_left) = 1 THEN o.receiver_left[1] END) AS receiver_key
    FROM others o
)
INSERT INTO neighbor_links_daily (day, kind, sender, receiver, sender_prefix, receiver_prefix, sender_candidates, receiver_candidates,
                                  transmissions, observations,
                                  snr_count, snr_sum, snr_min, snr_max, rssi_count, rssi_sum, rssi_min, rssi_max,
                                  first_seen, last_seen, observers)
SELECT r.day, r.kind, r.sender_key, r.receiver_key, r.sender_prefix, r.receiver_prefix,
       CASE WHEN r.sender_key IS NULL AND cardinality(r.sender_left) > 1 THEN r.sender_left ELSE '{}'::text[] END,
       CASE WHEN r.receiver_key IS NULL AND cardinality(r.receiver_left) > 1 THEN r.receiver_left ELSE '{}'::text[] END,
       r.transmissions, r.observations,
       r.snr_count, r.snr_sum, r.snr_min, r.snr_max, r.rssi_count, r.rssi_sum, r.rssi_min, r.rssi_max,
       r.first_seen, r.last_seen, r.observers
FROM resolved r
WHERE (r.sender_key IS NOT NULL OR r.receiver_key IS NOT NULL
       OR cardinality(r.sender_left) > 1 OR cardinality(r.receiver_left) > 1)
  AND NOT (r.sender_key IS NOT NULL AND r.receiver_key IS NOT NULL AND r.sender_key = r.receiver_key)
  AND NOT (r.sender_prefix IS NOT NULL AND cardinality(r.sender_keys) > 0 AND cardinality(r.sender_left) = 0)
  AND NOT (r.receiver_prefix IS NOT NULL AND cardinality(r.receiver_keys) > 0 AND cardinality(r.receiver_left) = 0);

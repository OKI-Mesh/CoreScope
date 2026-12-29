-- name: GetTransmissionbyHash :one
SELECT id, first_seen FROM transmissions WHERE hash = $1;

-- name: InsertTransmission :one
-- A repeat of a known hash moves last_seen forward and, when the stored row
-- was an undecryptable channel message and this copy decrypted, takes the
-- decrypted channel_hash and decoded_json. A copy that fails to decrypt never
-- turns a decrypted row back into an encrypted one.
INSERT INTO transmissions (
    raw_hex, hash, first_seen, route_type, payload_type, payload_version,
    decoded_json, channel_hash, scope_name, from_pubkey, last_seen, code1, code2, channel_encrypted, scope_match
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
)
ON CONFLICT (hash) DO UPDATE SET
    first_seen        = LEAST(transmissions.first_seen, EXCLUDED.first_seen),
    last_seen         = GREATEST(transmissions.last_seen, EXCLUDED.last_seen),
    channel_hash      = CASE WHEN transmissions.channel_encrypted AND NOT EXCLUDED.channel_encrypted AND EXCLUDED.channel_hash IS NOT NULL
                             THEN EXCLUDED.channel_hash ELSE transmissions.channel_hash END,
    decoded_json      = CASE WHEN transmissions.channel_encrypted AND NOT EXCLUDED.channel_encrypted AND EXCLUDED.channel_hash IS NOT NULL
                             THEN EXCLUDED.decoded_json ELSE transmissions.decoded_json END,
    channel_encrypted = transmissions.channel_encrypted AND EXCLUDED.channel_encrypted
RETURNING id, (xmax = 0) AS inserted;

-- name: UpdateTransmissionFirstSeen :one
UPDATE transmissions SET first_seen = $1 WHERE id = $2 RETURNING id;

-- name: BumpTxLastSeen :exec
UPDATE transmissions
SET last_seen = $1
WHERE id = $2 AND last_seen < $1;

-- name: PruneTransmissionsBatch :execrows
-- A transmission goes when it has not been heard since the cutoff, so one that
-- is still being re-seen stays. last_seen drives the scan (idx_tx_activity);
-- first_seen is checked too, so a row is never pruned out of an hour that the
-- rollups have not finalized, even if its last_seen were ever below its
-- first_seen. The rollups attribute a transmission to the hour of first_seen.
WITH batch AS (
    SELECT id FROM transmissions
    WHERE last_seen < sqlc.arg(cutoff)::timestamptz
      AND first_seen < sqlc.arg(cutoff)::timestamptz
    ORDER BY last_seen, id
    LIMIT sqlc.arg(batch_size)::int
)
DELETE FROM transmissions WHERE id IN (SELECT id FROM batch);

-- name: CountFloodAdvertsForNode :one
SELECT COUNT(*)::bigint
FROM transmissions
WHERE from_pubkey = sqlc.arg(pubkey)
  AND payload_type = sqlc.arg(payload_type)
  AND route_type = ANY(sqlc.arg(route_types)::int[])
  AND first_seen > sqlc.arg(cutoff);

-- name: GetTransmissionIDByHash :one
SELECT id FROM transmissions WHERE hash = $1;

-- name: CountTransmissions :one
SELECT COUNT(*)::bigint FROM transmissions;

-- name: CountTransmissionsSince :one
-- since NULL = no retention filter.
SELECT COUNT(*)::bigint
FROM transmissions t2
WHERE (sqlc.narg(since)::timestamptz IS NULL OR t2.last_seen >= sqlc.narg(since)::timestamptz);

-- name: ListTransmissionsChunk :many
SELECT id, hash, raw_hex, first_seen, route_type, payload_type, decoded_json, scope_name, scope_match
FROM transmissions
WHERE id > sqlc.arg(after_id)::bigint
  AND (sqlc.narg(since)::timestamptz IS NULL OR last_seen >= sqlc.narg(since)::timestamptz)
  AND (sqlc.narg(until)::timestamptz IS NULL OR last_seen <  sqlc.narg(until)::timestamptz)
ORDER BY id ASC
LIMIT sqlc.arg(row_limit)::bigint;

-- name: CountTransmissionsByFromPubkeys :one
SELECT COUNT(*)::bigint
FROM transmissions t
WHERE t.from_pubkey = ANY(sqlc.arg(pubkeys)::text[])
  AND (sqlc.narg(since)::timestamptz IS NULL OR t.first_seen >= sqlc.narg(since)::timestamptz)
  AND (sqlc.narg(until)::timestamptz IS NULL OR t.first_seen <= sqlc.narg(until)::timestamptz);

-- name: PageTransmissionIDsByFromPubkeysDesc :many
SELECT t.id
FROM transmissions t
WHERE t.from_pubkey = ANY(sqlc.arg(pubkeys)::text[])
  AND (sqlc.narg(since)::timestamptz IS NULL OR t.first_seen >= sqlc.narg(since)::timestamptz)
  AND (sqlc.narg(until)::timestamptz IS NULL OR t.first_seen <= sqlc.narg(until)::timestamptz)
ORDER BY t.id DESC
LIMIT sqlc.arg(row_limit)::bigint OFFSET sqlc.arg(row_offset)::bigint;

-- name: PageTransmissionIDsByFromPubkeysAsc :many
SELECT t.id
FROM transmissions t
WHERE t.from_pubkey = ANY(sqlc.arg(pubkeys)::text[])
  AND (sqlc.narg(since)::timestamptz IS NULL OR t.first_seen >= sqlc.narg(since)::timestamptz)
  AND (sqlc.narg(until)::timestamptz IS NULL OR t.first_seen <= sqlc.narg(until)::timestamptz)
ORDER BY t.id ASC
LIMIT sqlc.arg(row_limit)::bigint OFFSET sqlc.arg(row_offset)::bigint;

-- name: ListPacketsByIDs :many
SELECT
    t.id,
    t.raw_hex,
    t.hash,
    t.first_seen,
    t.route_type,
    t.payload_type,
    t.decoded_json::text AS decoded_json,
    t.from_pubkey,
    (SELECT COUNT(*) FROM observations oc WHERE oc.transmission_id = t.id)::bigint AS observation_count,
    obs.pubkey                      AS observer_id,
    obs.name                        AS observer_name,
    COALESCE(obs.iata, '')::text    AS observer_iata,
    rep.id                          AS observation_id,
    rep.snr,
    rep.rssi,
    rep.score,
    rep.direction,
    rep.timestamp AS obs_timestamp,
    t.scope_name,
    t.scope_match,
    COALESCE(rep.hop_prefixes, '{}')::text[] AS hop_prefixes
FROM transmissions t
LEFT JOIN observations rep ON rep.id = (
    SELECT o.id
    FROM observations o
    WHERE o.transmission_id = t.id
    ORDER BY cardinality(o.hop_prefixes) DESC,
             o.id ASC
    LIMIT 1
)
LEFT JOIN observers obs ON obs.id = rep.observer_idx
WHERE t.id = ANY(@ids::bigint[])
ORDER BY array_position(@ids::bigint[], t.id);

-- name: GetMaxTransmissionID :one
SELECT COALESCE(MAX(id), 0)::bigint FROM transmissions;

-- name: ListUnmatchedTransmissions :many
SELECT t.id, t.raw_hex
FROM transmissions t
WHERE t.first_seen >= sqlc.arg(since)
  AND t.scope_match IN ('none', 'ambiguous')
  AND t.route_type = ANY(sqlc.arg(route_types)::int[])
ORDER BY t.first_seen DESC, t.id DESC
LIMIT sqlc.arg(row_limit)::bigint;

-- name: NthNewestTransmissionID :one
SELECT id
FROM transmissions
WHERE (sqlc.narg(since)::timestamptz IS NULL OR last_seen >= sqlc.narg(since)::timestamptz)
ORDER BY id DESC
OFFSET sqlc.arg(skip)::bigint
LIMIT 1;

-- name: CountFloodAdverts :one
SELECT COUNT(*)::bigint
FROM (
    SELECT 1
    FROM transmissions
    WHERE from_pubkey = sqlc.arg(pubkey)
      AND payload_type = sqlc.arg(payload_type)
      AND route_type = ANY(sqlc.arg(route_types)::int[])
      AND first_seen > sqlc.arg(since)::timestamptz
    LIMIT sqlc.arg(row_cap)::int
) AS capped;

-- name: ListGroupTextTransmissions :many
SELECT id, hash, raw_hex
FROM transmissions
WHERE payload_type = sqlc.arg(payload_type)
  AND id > sqlc.arg(after_id)
ORDER BY id
LIMIT sqlc.arg(row_limit)::bigint;

-- name: CountPackets :one
-- The packet list. Every filter is optional: a NULL (or empty observers) turns it off.
-- The three list queries and the count share this WHERE clause; keep them in step.
SELECT COUNT(*)::bigint
FROM transmissions t
WHERE (sqlc.narg(payload_type)::int IS NULL OR t.payload_type = sqlc.narg(payload_type)::int)
  AND (sqlc.narg(route_type)::int IS NULL OR t.route_type = sqlc.narg(route_type)::int)
  AND (sqlc.narg(hash)::text IS NULL OR t.hash = sqlc.narg(hash)::text)
  AND (sqlc.narg(obs_since)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp >= sqlc.narg(obs_since)::timestamptz))
  AND (sqlc.narg(obs_until)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp <= sqlc.narg(obs_until)::timestamptz))
  AND (sqlc.narg(first_seen_after)::timestamptz IS NULL OR t.first_seen > sqlc.narg(first_seen_after)::timestamptz)
  AND (sqlc.narg(first_seen_before)::timestamptz IS NULL OR t.first_seen < sqlc.narg(first_seen_before)::timestamptz)
  AND (sqlc.narg(from_pubkey)::text IS NULL OR t.from_pubkey = sqlc.narg(from_pubkey)::text)
  AND (sqlc.narg(channel_hash)::text IS NULL
       OR (t.channel_hash = sqlc.narg(channel_hash)::text
           AND t.channel_encrypted = sqlc.arg(channel_encrypted)::boolean))
  AND (cardinality(sqlc.arg(observers)::text[]) = 0 OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.pubkey = ANY(sqlc.arg(observers)::text[])))
  AND (sqlc.narg(region)::text IS NULL OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.iata = sqlc.narg(region)::text));


-- name: ListPacketIDsAsc :many
SELECT t.id
FROM transmissions t
WHERE (sqlc.narg(payload_type)::int IS NULL OR t.payload_type = sqlc.narg(payload_type)::int)
  AND (sqlc.narg(route_type)::int IS NULL OR t.route_type = sqlc.narg(route_type)::int)
  AND (sqlc.narg(hash)::text IS NULL OR t.hash = sqlc.narg(hash)::text)
  AND (sqlc.narg(obs_since)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp >= sqlc.narg(obs_since)::timestamptz))
  AND (sqlc.narg(obs_until)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp <= sqlc.narg(obs_until)::timestamptz))
  AND (sqlc.narg(first_seen_after)::timestamptz IS NULL OR t.first_seen > sqlc.narg(first_seen_after)::timestamptz)
  AND (sqlc.narg(first_seen_before)::timestamptz IS NULL OR t.first_seen < sqlc.narg(first_seen_before)::timestamptz)
  AND (sqlc.narg(from_pubkey)::text IS NULL OR t.from_pubkey = sqlc.narg(from_pubkey)::text)
  AND (sqlc.narg(channel_hash)::text IS NULL
       OR (t.channel_hash = sqlc.narg(channel_hash)::text
           AND t.channel_encrypted = sqlc.arg(channel_encrypted)::boolean))
  AND (cardinality(sqlc.arg(observers)::text[]) = 0 OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.pubkey = ANY(sqlc.arg(observers)::text[])))
  AND (sqlc.narg(region)::text IS NULL OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.iata = sqlc.narg(region)::text))
ORDER BY t.id ASC
OFFSET sqlc.arg(row_offset)::bigint
LIMIT sqlc.arg(row_limit)::bigint;


-- name: ListPacketIDsDesc :many
SELECT t.id
FROM transmissions t
WHERE (sqlc.narg(payload_type)::int IS NULL OR t.payload_type = sqlc.narg(payload_type)::int)
  AND (sqlc.narg(route_type)::int IS NULL OR t.route_type = sqlc.narg(route_type)::int)
  AND (sqlc.narg(hash)::text IS NULL OR t.hash = sqlc.narg(hash)::text)
  AND (sqlc.narg(obs_since)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp >= sqlc.narg(obs_since)::timestamptz))
  AND (sqlc.narg(obs_until)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp <= sqlc.narg(obs_until)::timestamptz))
  AND (sqlc.narg(first_seen_after)::timestamptz IS NULL OR t.first_seen > sqlc.narg(first_seen_after)::timestamptz)
  AND (sqlc.narg(first_seen_before)::timestamptz IS NULL OR t.first_seen < sqlc.narg(first_seen_before)::timestamptz)
  AND (sqlc.narg(from_pubkey)::text IS NULL OR t.from_pubkey = sqlc.narg(from_pubkey)::text)
  AND (sqlc.narg(channel_hash)::text IS NULL
       OR (t.channel_hash = sqlc.narg(channel_hash)::text
           AND t.channel_encrypted = sqlc.arg(channel_encrypted)::boolean))
  AND (cardinality(sqlc.arg(observers)::text[]) = 0 OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.pubkey = ANY(sqlc.arg(observers)::text[])))
  AND (sqlc.narg(region)::text IS NULL OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.iata = sqlc.narg(region)::text))
ORDER BY t.id DESC
OFFSET sqlc.arg(row_offset)::bigint
LIMIT sqlc.arg(row_limit)::bigint;


-- name: ListGroupedPackets :many
SELECT t.hash, t.first_seen, upper(encode(t.raw_hex, 'hex'))::text AS raw_hex,
       COALESCE(t.decoded_json, '')::text AS decoded_json,
       t.payload_type, t.route_type, t.scope_name,
       (SELECT COUNT(*) FROM observations oi WHERE oi.transmission_id = t.id)::int AS count,
       (SELECT COUNT(DISTINCT oi.observer_idx) FROM observations oi WHERE oi.transmission_id = t.id)::int AS observer_count,
       t.last_seen AS latest,
       obs.pubkey AS observer_id, obs.name AS observer_name,
       COALESCE(obs.iata, '')::text AS observer_iata,
       o.snr, o.rssi,
       COALESCE(o.hop_prefixes, '{}')::text[] AS hop_prefixes,
       COALESCE((SELECT array_agg(DISTINCT obi.iata ORDER BY obi.iata)
               FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
              WHERE oi.transmission_id = t.id
                AND obi.iata IS NOT NULL), '{}')::text[] AS distinct_iatas
FROM transmissions t
LEFT JOIN LATERAL (
    SELECT oo.id, oo.observer_idx, oo.snr, oo.rssi, oo.hop_prefixes
    FROM observations oo
    WHERE oo.transmission_id = t.id
    ORDER BY cardinality(oo.hop_prefixes) DESC, oo.id ASC
    LIMIT 1
) o ON true
LEFT JOIN observers obs ON obs.id = o.observer_idx
WHERE (sqlc.narg(payload_type)::int IS NULL OR t.payload_type = sqlc.narg(payload_type)::int)
  AND (sqlc.narg(route_type)::int IS NULL OR t.route_type = sqlc.narg(route_type)::int)
  AND (sqlc.narg(hash)::text IS NULL OR t.hash = sqlc.narg(hash)::text)
  AND (sqlc.narg(obs_since)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp >= sqlc.narg(obs_since)::timestamptz))
  AND (sqlc.narg(obs_until)::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp <= sqlc.narg(obs_until)::timestamptz))
  AND (sqlc.narg(first_seen_after)::timestamptz IS NULL OR t.first_seen > sqlc.narg(first_seen_after)::timestamptz)
  AND (sqlc.narg(first_seen_before)::timestamptz IS NULL OR t.first_seen < sqlc.narg(first_seen_before)::timestamptz)
  AND (sqlc.narg(from_pubkey)::text IS NULL OR t.from_pubkey = sqlc.narg(from_pubkey)::text)
  AND (sqlc.narg(channel_hash)::text IS NULL
       OR (t.channel_hash = sqlc.narg(channel_hash)::text
           AND t.channel_encrypted = sqlc.arg(channel_encrypted)::boolean))
  AND (cardinality(sqlc.arg(observers)::text[]) = 0 OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.pubkey = ANY(sqlc.arg(observers)::text[])))
  AND (sqlc.narg(region)::text IS NULL OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.iata = sqlc.narg(region)::text))
ORDER BY t.last_seen DESC, t.id DESC
OFFSET sqlc.arg(row_offset)::bigint
LIMIT sqlc.arg(row_limit)::bigint;

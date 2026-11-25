-- name: ListNeighborLinks :many
SELECT day, kind, COALESCE(sender, '')::text AS sender, COALESCE(receiver, '')::text AS receiver,
       COALESCE(sender_prefix, '')::text AS sender_prefix, COALESCE(receiver_prefix, '')::text AS receiver_prefix,
       sender_candidates::text[] AS sender_candidates, receiver_candidates::text[] AS receiver_candidates, transmissions, observations,
       snr_count, COALESCE(snr_sum, 0)::float8 AS snr_sum, COALESCE(snr_min, 0)::float8 AS snr_min, COALESCE(snr_max, 0)::float8 AS snr_max,
       rssi_count, COALESCE(rssi_sum, 0)::float8 AS rssi_sum, COALESCE(rssi_min, 0)::float8 AS rssi_min, COALESCE(rssi_max, 0)::float8 AS rssi_max,
       first_seen, last_seen
FROM neighbor_links_daily
WHERE day >= sqlc.arg(from_day)::date AND day < sqlc.arg(to_day)::date
ORDER BY day, kind, sender NULLS FIRST, receiver NULLS FIRST, sender_prefix NULLS FIRST, receiver_prefix NULLS FIRST;

-- name: ListNodePubkeysByRegion :many
-- The nodes whose adverts were heard by an observer with one of the IATA codes.
SELECT DISTINCT node_pubkey
FROM node_regions
WHERE iata = ANY(sqlc.arg(codes)::text[])
ORDER BY node_pubkey;

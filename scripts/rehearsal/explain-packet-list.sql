-- Rehearsal: query plans for the packet list (CountPackets and ListPacketIDsDesc).
--
-- Both queries switch each filter off with "narg IS NULL OR ...". Postgres may
-- keep a generic plan that ignores the index a custom plan would use, so every
-- filter shape runs under both plan modes and the timings can be compared.
--
--   psql "$DATABASE_URL" \
--     -v payload_type=4 -v route_type=1 -v hash=<hash from transmissions> \
--     -v node_pk=<public_key of a busy node> -v observer_pk=<pubkey of a busy observer> \
--     -v region=<an iata, for example CVG> -v channel=<a channel_hash with traffic> \
--     -f scripts/rehearsal/explain-packet-list.sql > explain-packet-list.txt
--
--   grep -E '^(== |.*Execution Time)' explain-packet-list.txt
--
-- Read it as: a shape whose generic time is far above its custom time is the one
-- to split into its own sqlc query. Run it on the loaded, ANALYZEd database, after
-- one warm-up pass so the cache is the same for every shape.

\set ON_ERROR_STOP on
\timing off

PREPARE packet_count(int, int, text, timestamptz, timestamptz, timestamptz, timestamptz, text, text, boolean, text[], text) AS
SELECT COUNT(*)::bigint
FROM transmissions t
WHERE ($1::int IS NULL OR t.payload_type = $1::int)
  AND ($2::int IS NULL OR t.route_type = $2::int)
  AND ($3::text IS NULL OR t.hash = $3::text)
  AND ($4::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp >= $4::timestamptz))
  AND ($5::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp <= $5::timestamptz))
  AND ($6::timestamptz IS NULL OR t.first_seen > $6::timestamptz)
  AND ($7::timestamptz IS NULL OR t.first_seen < $7::timestamptz)
  AND ($8::text IS NULL OR t.from_pubkey = $8::text)
  AND ($9::text IS NULL
       OR (t.channel_hash = $9::text
           AND t.channel_encrypted = $10::boolean))
  AND (cardinality($11::text[]) = 0 OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.pubkey = ANY($11::text[])))
  AND ($12::text IS NULL OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.iata = $12::text));

PREPARE packet_ids(int, int, text, timestamptz, timestamptz, timestamptz, timestamptz, text, text, boolean, text[], text, bigint, bigint) AS
SELECT t.id
FROM transmissions t
WHERE ($1::int IS NULL OR t.payload_type = $1::int)
  AND ($2::int IS NULL OR t.route_type = $2::int)
  AND ($3::text IS NULL OR t.hash = $3::text)
  AND ($4::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp >= $4::timestamptz))
  AND ($5::timestamptz IS NULL OR EXISTS (
        SELECT 1 FROM observations oi
        WHERE oi.transmission_id = t.id AND oi.timestamp <= $5::timestamptz))
  AND ($6::timestamptz IS NULL OR t.first_seen > $6::timestamptz)
  AND ($7::timestamptz IS NULL OR t.first_seen < $7::timestamptz)
  AND ($8::text IS NULL OR t.from_pubkey = $8::text)
  AND ($9::text IS NULL
       OR (t.channel_hash = $9::text
           AND t.channel_encrypted = $10::boolean))
  AND (cardinality($11::text[]) = 0 OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.pubkey = ANY($11::text[])))
  AND ($12::text IS NULL OR EXISTS (
        SELECT 1 FROM observations oi JOIN observers obi ON obi.id = oi.observer_idx
        WHERE oi.transmission_id = t.id AND obi.iata = $12::text))
ORDER BY t.id DESC
OFFSET $13::bigint
LIMIT $14::bigint;

\echo
\echo ############ force_custom_plan ############
SET plan_cache_mode = force_custom_plan;

\echo == force_custom_plan | no filter | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_custom_plan | no filter | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | payload type | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(:payload_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_custom_plan | payload type | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(:payload_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | route type | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, :route_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_custom_plan | route type | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, :route_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | hash | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, :'hash', NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_custom_plan | hash | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, :'hash', NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | node (from_pubkey) | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'node_pk', NULL, false, '{}', NULL);
\echo == force_custom_plan | node (from_pubkey) | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'node_pk', NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | one observer | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL);
\echo == force_custom_plan | one observer | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL, 0, 50);

\echo == force_custom_plan | region | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', :'region');
\echo == force_custom_plan | region | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', :'region', 0, 50);

\echo == force_custom_plan | channel | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'channel', false, '{}', NULL);
\echo == force_custom_plan | channel | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'channel', false, '{}', NULL, 0, 50);

\echo == force_custom_plan | first_seen after (last day) | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, '{}', NULL);
\echo == force_custom_plan | first_seen after (last day) | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | observation window (last hour) | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, now() - interval '1 hour', NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_custom_plan | observation window (last hour) | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, now() - interval '1 hour', NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_custom_plan | payload type + observer + last day | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(:payload_type, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL);
\echo == force_custom_plan | payload type + observer + last day | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(:payload_type, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL, 0, 50);

\echo
\echo ############ force_generic_plan ############
SET plan_cache_mode = force_generic_plan;

\echo == force_generic_plan | no filter | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_generic_plan | no filter | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | payload type | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(:payload_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_generic_plan | payload type | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(:payload_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | route type | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, :route_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_generic_plan | route type | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, :route_type, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | hash | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, :'hash', NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_generic_plan | hash | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, :'hash', NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | node (from_pubkey) | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'node_pk', NULL, false, '{}', NULL);
\echo == force_generic_plan | node (from_pubkey) | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'node_pk', NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | one observer | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL);
\echo == force_generic_plan | one observer | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL, 0, 50);

\echo == force_generic_plan | region | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', :'region');
\echo == force_generic_plan | region | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '{}', :'region', 0, 50);

\echo == force_generic_plan | channel | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'channel', false, '{}', NULL);
\echo == force_generic_plan | channel | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, :'channel', false, '{}', NULL, 0, 50);

\echo == force_generic_plan | first_seen after (last day) | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, '{}', NULL);
\echo == force_generic_plan | first_seen after (last day) | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | observation window (last hour) | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(NULL, NULL, NULL, now() - interval '1 hour', NULL, NULL, NULL, NULL, NULL, false, '{}', NULL);
\echo == force_generic_plan | observation window (last hour) | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(NULL, NULL, NULL, now() - interval '1 hour', NULL, NULL, NULL, NULL, NULL, false, '{}', NULL, 0, 50);

\echo == force_generic_plan | payload type + observer + last day | count
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_count(:payload_type, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL);
\echo == force_generic_plan | payload type + observer + last day | first page of ids
EXPLAIN (ANALYZE, BUFFERS, SETTINGS) EXECUTE packet_ids(:payload_type, NULL, NULL, NULL, NULL, now() - interval '1 day', NULL, NULL, NULL, false, ARRAY[:'observer_pk'], NULL, 0, 50);

RESET plan_cache_mode;
DEALLOCATE packet_count;
DEALLOCATE packet_ids;

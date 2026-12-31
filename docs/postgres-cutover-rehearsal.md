# Postgres cutover rehearsal

A rehearsal is the real cutover run against a copy of production and a scratch
Postgres, with nothing pointing at production. It answers four questions:

1. Does the ETL load a real snapshot, and does every row reconcile?
2. Does `corescope-analytics -once` build the rollups and then prune to
   `retention.packetDays` without losing lifetime totals?
3. Are the packet-list queries fast on the loaded data (the `narg IS NULL OR ...`
   plans)?
4. How long does each step take, so the downtime window is a measured number?

Run it on the final build. When the code changes after a rehearsal, repeat
sections 4 to 8 on the new build before the real cutover.

## 0. Rules for the whole run

- Never point `-dsn`, `DATABASE_URL` or `db.connectionString` at the production
  Postgres. The ETL refuses a non-empty target, but the analytics, ingestor and
  server do not refuse anything. Use a database named `rehearsal_YYYYMMDD`.
- Never open the live SQLite file for anything but taking the copy. Only a `VACUUM INTO` or `.backup` copy is ever read.
- Do not run the ingestor against the production MQTT brokers. A second
  subscriber with the same client id kicks the real one off.
- Never run the dry run in the database you will commit into. A dry run rolls back
  its rows, and the dead space it leaves in the tables and indexes is only partly
  reused by the committed load: the rehearsal database came out at 57 GB, with a
  `observations_pkey` of 4 GB where about 1.3 GB would do. Give the dry run its own
  database, or drop and recreate the target between the two runs.
- On the TrueNAS host the repository folder is not writable by `truenas_admin`, so
  redirect logs and the rehearsal config to `/tmp` (a `>` redirect runs as you, so
  `sudo` in front of the command does not help; use `| sudo tee`). Run `psql` as
  `sudo docker exec -i rehearsal-pg psql -U corescope ...`. A copy of the production
  config made for the rehearsal holds real keys: delete it with `sudo rm` when done.
- Write every number in section 10 down as you go. A rehearsal that is not
  recorded has to be repeated.

## 1. Before you start

- [ ] The checkout is the commit you will deploy and the full suite is green on Postgres 18
      (`go vet ./...`, `go test -race ./cmd/ingestor ./cmd/analytics ./internal/...`,
      `cd cmd/server && go test -race ./...`, `bash scripts/check-db-boundary.sh`).
- [ ] `sqlc generate` leaves no diff.
- [ ] A host the size of the production VM: 8 GB memory and 7 vCPU. Timings from a
      bigger machine understate the downtime window.
- [ ] Docker, `sqlite3`, `psql` 18 or newer (or use `docker exec`), and `go`.
- [ ] GNU time (`/usr/bin/time -v`) for peak memory. On Debian and Ubuntu it is the
      `time` package.
- [ ] Decide `PACKET_DAYS`, the production retention window (candidate 14).
- [ ] Write down the release tag of the last SQLite-capable image. It is the
      rollback target (epic 11.3 and Feature 12).

```bash
export PACKET_DAYS=14
export REHEARSAL_DB=rehearsal_$(date -u +%Y%m%d)
export SNAPSHOT=/data/rehearsal/snapshot.db
export DATABASE_URL="postgres://corescope:<password>@localhost:5432/${REHEARSAL_DB}"
```

## 2. Scratch Postgres

Use the image the tests and CI use, with the starting settings from epic 11.5.

```bash
docker run -d --name rehearsal-pg \
  -e POSTGRES_USER=corescope -e POSTGRES_PASSWORD=<password> -e POSTGRES_DB=${REHEARSAL_DB} \
  -p 5432:5432 --shm-size=512m -v rehearsal-pgdata:/var/lib/postgresql \
  imresamu/postgis:18-3.6 \
  -c shared_buffers=1GB -c effective_cache_size=3GB -c work_mem=16MB \
  -c maintenance_work_mem=256MB -c max_connections=40 -c random_page_cost=1.1 \
  -c max_parallel_workers_per_gather=2 -c jit=off -c max_wal_size=4GB \
  -c shared_preload_libraries=pg_stat_statements

psql "$DATABASE_URL" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
```

Build the binaries from the final commit and migrate the empty database:

```bash
go build -o bin/corescope-migrate   ./cmd/migrate
go build -o bin/corescope-analytics ./cmd/analytics
go build -o bin/corescope-server    ./cmd/server
go build -o bin/corescope-ingestor  ./cmd/ingestor
(cd cmd/etl && go build -o ../../bin/corescope-etl .)    # cmd/etl has its own go.mod

./bin/corescope-migrate -dsn "$DATABASE_URL"
./bin/corescope-migrate -dsn "$DATABASE_URL" -status      # current == latest
```

## 3. Take the snapshot and check it

On the production host, off-peak. Both ways read the whole file, so note how long
it takes, how it affects the live server, and check free space first: the copy is
about as large as the database (`df -h` on the target directory).

For the rehearsal, while production keeps running, `VACUUM INTO` writes a compacted,
consistent copy from a read transaction:

```bash
time sqlite3 /path/to/meshcore.db "VACUUM INTO '${SNAPSHOT}'"
sqlite3 "$SNAPSHOT" "PRAGMA integrity_check;"                   # ok
```

The real cutover stops the ingestor first and uses `.backup`, so nothing writes
while the copy is taken:

```bash
time sqlite3 /path/to/meshcore.db ".backup ${SNAPSHOT}"
sqlite3 "$SNAPSHOT" "PRAGMA integrity_check;"                   # ok
```

Record the SQLite counts. Section 6 compares them with Postgres.

```bash
sqlite3 "$SNAPSHOT" "
SELECT 'transmissions', count(*) FROM transmissions UNION ALL
SELECT 'observations',  count(*) FROM observations  UNION ALL
SELECT 'nodes',         (SELECT count(*) FROM nodes) + (SELECT count(*) FROM inactive_nodes) UNION ALL
SELECT 'observers',     count(*) FROM observers;"
```

Pre-checks from epic 10 (each should match what the ETL reports later):

```bash
# duplicate node keys after lowercasing: must be empty
sqlite3 "$SNAPSHOT" "SELECT lower(public_key), count(*) FROM nodes GROUP BY 1 HAVING count(*) > 1;"
# short or prefix-shaped node keys
sqlite3 "$SNAPSHOT" "SELECT count(*) FROM nodes WHERE length(public_key) <> 64;"
# observers whose id is not hex
sqlite3 "$SNAPSHOT" "SELECT o.id, o.packet_count, count(x.id) AS observation_rows
  FROM observers o LEFT JOIN observations x ON x.observer_idx = o.rowid
  WHERE o.id GLOB '*[^0-9a-fA-F]*' GROUP BY o.id;"
# IATA codes that will not survive normalisation
sqlite3 "$SNAPSHOT" "SELECT iata, count(*) FROM observers
  WHERE iata IS NOT NULL AND NOT (iata GLOB '[A-Z][A-Z][A-Z]') GROUP BY iata;"
```

## 4. ETL: dry run, then commit

The decided path loads the full history, lets the analytics job roll it up, then
prunes. That means `-since` is left out.

The dry run belongs to the rehearsal only. The real cutover runs `-commit` once,
because the rehearsal has already shown that the load reconciles, and a dry run
costs a full load of downtime. Whenever a load stops before it commits, for any
reason, recreate the target before the next attempt: a rolled-back load leaves dead
space that the next load only partly reuses. Recreate means drop the database, create
it again and migrate it again (the first migration creates the PostGIS extension):

```bash
docker exec -i rehearsal-pg psql -U corescope -d postgres \
  -c "DROP DATABASE ${REHEARSAL_DB} WITH (FORCE)" \
  -c "CREATE DATABASE ${REHEARSAL_DB}"
./bin/corescope-migrate -dsn "$DATABASE_URL"
```

```bash
# dry run: the load runs in full and rolls back
/usr/bin/time -v ./bin/corescope-etl -sqlite "$SNAPSHOT" -dsn "$DATABASE_URL" 2>&1 | tee etl-dry-run.txt

# keep the Problem lines, the reconciliation and the sampled-comparison result
grep -iE "problem|mismatch|differs|unexplained" etl-dry-run.txt

# ground truth against the snapshot
# cmd/etl is its own Go module, so run the test from inside it. It needs Docker, or TEST_PG_DSN
# pointing at a scratch Postgres.
(cd cmd/etl && ETL_SNAPSHOT="$SNAPSHOT" go test -run GroundTruth -count=1 .)

# recreate and migrate the target (the commands above) before the load, then the real load
/usr/bin/time -v ./bin/corescope-etl -sqlite "$SNAPSHOT" -dsn "$DATABASE_URL" -commit 2>&1 | tee etl-commit.txt
```

Pass criteria: the sampled comparison reports zero unexplained differences, the
reconciliation balances for every table, there is no `stored hash differs` line, and
the three non-hex observers (`DEVICE`, `NEGUS_ETHERMESH_1W`, `neonhub`, none with
observations) and the IATA fixes (one value that is not three letters set to NULL,
one trimmed and upper-cased) are named in the report. From `/usr/bin/time -v`
record "Elapsed (wall clock)" and "Maximum resident set size" for both runs.

After the committed load, before the analytics job, give the planner statistics and
check that it will use the index for a day of observations. `observations.transmission_id`
carries `n_distinct = -0.077` from the base migration, because ANALYZE alone
estimated 37 thousand distinct values where there are about four million, and the
planner then scanned the whole table for every day of the rollup:

```sql
VACUUM (ANALYZE, VERBOSE);

SELECT attname, n_distinct FROM pg_stats
WHERE tablename = 'observations' AND attname = 'transmission_id';   -- -0.077

EXPLAIN (ANALYZE, BUFFERS)
SELECT date_trunc('hour', t.first_seen, 'UTC'), t.payload_type, cardinality(o.hop_prefixes), count(*)
FROM observations o JOIN transmissions t ON t.id = o.transmission_id
WHERE t.first_seen >= '<a day inside the data>' AND t.first_seen < '<the next day>'
GROUP BY 1, 2, 3;
```

The plan must use `Index Scan using idx_observations_tx_ts` and finish in about a
second. A `Parallel Seq Scan on observations` means the statistic is missing, and
the rollup would take hours.

Optional comparison run: the same load with the production cutoff
(`-since $(date -u -d "${PACKET_DAYS} days ago" +%Y-%m-%dT00:00:00Z)`) into a second
scratch database. Only do it if the full load is too slow for the downtime window:
it inserts about 18% of the observations at 14 days but still reads every SQLite row.

## 5. Analytics: rollup, then retention

`-once` runs every job once and exits: rollup, network-history backfill, neighbors,
node regions, scope audit, then retention. The config must carry the production
retention window and the scratch DSN.

```bash
cat > rehearsal-config.json <<'JSON'
{ "db": { "connectionString": "postgres://corescope:<password>@localhost:5432/<REHEARSAL_DB>" },
  "retention": { "packetDays": 14 } }
JSON
# replace the placeholders, and add the rest of the production config
# (regions, scopes, observer retention) before running

/usr/bin/time -v ./bin/corescope-analytics -config rehearsal-config.json -once 2>&1 | tee analytics-once.txt
```

The rollup prints nothing until it finishes. To see it work, run these from another
terminal. Each day deletes and reinserts its rows, so the counters show the pace;
a run that fails keeps the days it finished final and the next run resumes there:

```sql
SELECT now(), n_tup_ins, n_tup_del FROM pg_stat_user_tables WHERE relname = 'hop_stats_hourly';
SELECT pid, state, wait_event_type, now() - query_start AS running, left(query, 70)
FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle';
```

Measured pace: with the statistic in place the rollup of a recent window took 23 minutes
18 seconds. After the planner and query fixes (the `n_distinct` statistic, a materialized
`keys` CTE in the discovery responders and stats queries, and cheaper hex checks in the
neighbor links) the same window took 6 minutes 17 seconds. A full year has not been timed
since; an estimate from that ratio is 1.3 to 1.9 hours, and the prune of the rows older than
`packetDays` took 49 minutes to 1 hour 14 minutes on the two copies it was tried on. Time the
full run on the final build and replace these numbers.

Read `analytics-once.txt`:

- The `[rollup]` lines come first and report the hours rolled and `rolled_through`.
- `[prune] deleted N transmissions, ...` is the retention result. N is everything older
  than `packetDays`.
- `[prune] packets skipped: rollup_state has no row yet` means the rollup did not run
  or failed, so nothing was pruned. Fix the rollup and run again.
- `[prune] WARN: rollups are final only through ...` means the packet prune was held
  back to the rollup's watermark. Look at the `[rollup]` lines before going on.

Record the wall-clock time of the whole run and, where the log splits it, of the
rollup and of the prune.

## 6. Validate the loaded database

Lifetime totals must survive the prune: the rollup tables now hold history for rows
that no longer exist.

```sql
-- rolled_through is at the cutoff day (today minus the rollup window) or later
SELECT name, rolled_through, updated_at FROM rollup_state;
SELECT min(last_seen), max(last_seen), count(*) FROM transmissions;

-- the raw window is about packetDays wide (14 here). The prune keeps a transmission
-- whose last_seen is still inside the window, even when its first_seen is older, so a
-- few thousand older rows remain by design: judge the window by last_seen.
SELECT min(last_seen) >= now() - interval '15 days' AS window_ok FROM transmissions;

-- lifetime totals from the rollups equal the SQLite totals from section 3,
-- minus rows the ETL report counted as dropped, skipped or merged
SELECT sum(transmissions) AS transmissions, sum(observations) AS observations
FROM packet_stats_hourly;
```

Also check and write down:

- Row counts of `nodes`, `observers`, `neighbor_links_daily` and `observer_metrics`
  against the ETL report.
- `SELECT count(*) FROM nodes WHERE default_scope IS NULL` against the snapshot.
- Table sizes after the prune:

  ```sql
  SELECT relname, pg_size_pretty(pg_total_relation_size(oid))
  FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace
  ORDER BY pg_total_relation_size(oid) DESC LIMIT 15;
  ```

- Dead tuples right after the prune and again 30 minutes later; autovacuum has to
  keep up:

  ```sql
  SELECT relname, n_dead_tup, last_autovacuum
  FROM pg_stat_user_tables ORDER BY n_dead_tup DESC LIMIT 10;
  ```

- `/api/stats` lifetime totals from the server started in section 7, against the
  production `/api/stats` at the time of the snapshot.

## 7. Start the apps against the scratch database

Server first. It is read-only and loads the packet store at startup, which is the
cold start the healthcheck window has to cover.

```bash
cp rehearsal-config.json config.json     # the server reads config.json from -config-dir
/usr/bin/time -v ./bin/corescope-server -config-dir . -port 3999 -dsn "$DATABASE_URL" 2>&1 | tee server-start.txt
curl -s localhost:3999/api/healthz       # wait for "ready":true; record the seconds
curl -s localhost:3999/api/stats
```

Record the time to ready and the server's resident memory at idle and after a few
page loads. Then start `corescope-ingestor` once, only with no MQTT sources or
against a throwaway local broker: it must find the schema migrated, apply nothing,
and start. Never give it a production broker.

## 8. Packet-list plans and `pg_stat_statements`

Warm the cache with one pass of the pages that matter (packets, a node page, an
observer page, the map, analytics), then reset and measure:

```bash
psql "$DATABASE_URL" -c "SELECT pg_stat_statements_reset()"
# click through the UI, or script the main endpoints against localhost:3999
psql "$DATABASE_URL" -c "SELECT calls, round(total_exec_time) AS total_ms,
  round(mean_exec_time::numeric, 1) AS mean_ms, left(query, 110) AS query
  FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 25"
```

Then the plan check for the packet list. Pick a busy node, observer, region and
channel from the loaded data:

```bash
psql "$DATABASE_URL" \
  -v payload_type=4 -v route_type=1 \
  -v hash=<a hash> -v node_pk=<node public_key> -v observer_pk=<observer pubkey> \
  -v region=<iata> -v channel=<channel_hash> \
  -f scripts/rehearsal/explain-packet-list.sql > explain-packet-list.txt

grep -E '^(== |.*Execution Time)' explain-packet-list.txt
```

Every shape runs with a custom and a generic plan. A shape whose generic time is much
higher than its custom time (for example a node filter doing a sequential scan of
`transmissions`) needs its own sqlc query. Send me `explain-packet-list.txt`: the
slowest shapes tell me which ones to split.

## 9. Backup and restore

A backup that has never been restored is untested, and the rollup tables cannot be
rebuilt once the raw rows are pruned.

```bash
time docker exec rehearsal-pg pg_dump -U corescope -Fc ${REHEARSAL_DB} > rehearsal.dump
ls -lh rehearsal.dump
docker exec rehearsal-pg createdb -U corescope rehearsal_restore
time docker exec -i rehearsal-pg pg_restore -U corescope -d rehearsal_restore < rehearsal.dump
```

Then compare the row counts of the large tables, and `sum(transmissions)` from
`packet_stats_hourly`, between `${REHEARSAL_DB}` and `rehearsal_restore`.

## 10. What to record

| Item | Value |
|---|---|
| `VACUUM INTO` or `.backup` of the snapshot: seconds, file size, effect on the live server | |
| ETL dry run: wall clock, peak RSS | |
| ETL committed run: wall clock, peak RSS | |
| ETL report: every `Problem` line, dropped, skipped and merged counts | |
| `corescope-analytics -once`: wall clock (rollup, prune) | |
| Rows pruned, `rolled_through`, oldest raw `last_seen` | |
| Lifetime totals: SQLite against `packet_stats_hourly` | |
| Table sizes after the prune; `n_dead_tup` at 0 and 30 minutes | |
| Server cold start (time to ready), server RSS | |
| Slowest packet-list shapes, custom against generic | |
| Top 10 statements by total time | |
| Backup size and time; restore time; counts match | |

The downtime window for the real cutover is: stop the ingestor, `.backup`, the
committed ETL, `corescope-analytics -once`, validation, config flip, server cold
start, smoke test. Add the measured times and a margin of at least 50%.

## 11. The real cutover, from the same steps

1. Announce. Pull the rollback image tag (section 1) onto the host and keep it.
2. Stop the ingestor. Take the `.backup` (section 3).
3. Create the empty Postgres, migrate it (section 2), run the committed ETL (section 4)
   with `-commit` straight away: no dry run. If it stops before it commits, drop and
   create the database and migrate it again before you retry.
4. Run `corescope-analytics -once` with the production config (section 5).
5. Validate (section 6). Roll back if any pass criterion fails.
6. Set `retention.packetDays` and the DSN in the production config, then start the
   ingestor, the server and the analytics service. Smoke test: `/api/healthz`,
   `/api/stats` lifetime totals, a packet page, a node page, new packets arriving.
7. Keep the frozen `meshcore.db` and the rollback image until the validation window
   closes. Rolling back means redeploying the rollback tag against the frozen SQLite
   file; packets that arrived in Postgres after cutover are lost unless exported
   (epic Feature 12 leaves open whether that bounded loss is acceptable; decide it
   before the cutover, not during it).

The first prune after go-live happens about `PACKET_DAYS` later. On that day check
that `/api/stats` lifetime totals changed only by the traffic that arrived and that
`rollup_state.rolled_through` has advanced by the days since go-live.
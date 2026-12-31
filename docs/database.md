# Database

CoreScope stores everything in PostgreSQL 18 with the PostGIS extension available. The ingestor writes; the server reads.

## Connection

Both processes read the same setting. In `config.json`:

```json
{
  "db": {
    "connectionString": "postgres://corescope:change-me@localhost:5432/corescope"
  }
}
```

If `db.connectionString` is empty, the `DATABASE_URL` environment variable is used. The server also accepts a `-dsn` flag, which overrides both. The connection string carries the password, so CoreScope never logs it.

## Migrations

The ingestor applies pending schema migrations when it starts. The server does not migrate: it checks that the database is up to date and refuses to start otherwise, so start the ingestor first after an upgrade.

You can also run migrations by hand, for example from a deploy step:

```bash
corescope-migrate -dsn "$DATABASE_URL"            # apply pending migrations
corescope-migrate -dsn "$DATABASE_URL" -status    # show the applied and pending versions
```

The PostGIS extension must be available on the Postgres server.

Once a release that contains a migration has run against a production database, that migration file is never edited again. A schema change goes in a new numbered migration. Write it so the previous release still runs against it (add columns and tables, do not drop or rename them) and remove what is no longer used in a later release: a failed deploy rolls the images back but not the schema.

## Maintenance

Postgres reclaims space with autovacuum, so there are no vacuum settings in CoreScope and no one-time maintenance step. Retention (`retention.*` in `config.json`) deletes old rows (the analytics service runs it); autovacuum then makes that space reusable.

## Backups

Use Postgres tooling:

```bash
pg_dump --format=custom --file=corescope.dump "$DATABASE_URL"
pg_restore --dbname="$TARGET_DATABASE_URL" corescope.dump
```

## Moving from SQLite

This is a one-time conversion. `cmd/etl` reads a snapshot of the SQLite file (never the live file) and loads it into an empty, migrated Postgres database in a single transaction. Without `-commit` the load runs in full and rolls back, so a run without the flag is a dry run. Dry runs are for the rehearsal; the real cutover runs `-commit` once. Rehearse the whole procedure on a copy of production first: [postgres-cutover-rehearsal.md](postgres-cutover-rehearsal.md) has the pass criteria and the places where it is slow.

The ETL is in the image as `/app/corescope-etl`, so every command below runs from the compose stack, with the database address already in its environment. It is a one-time tool and will be removed from the image once the last SQLite database has been converted.

1. **Prepare.** Keep the image of the last SQLite release: it is the rollback target. Decide now whether packets that reach Postgres after go-live must survive a rollback, because they are lost unless exported. Check free disk. The snapshot is as large as the SQLite file, and Postgres needs several times that: the rehearsal database for 4.0 million transmissions and 51.9 million observations was 57 GB, part of it dead space from a dry run in the same database.
2. **Start only Postgres and migrate it.**

   ```bash
   docker compose up -d postgres
   docker compose run --rm --no-deps --entrypoint /app/corescope-migrate prod
   ```

3. **Stop the old ingestor and take the snapshot.** With the ingestor stopped nothing writes, so the snapshot is consistent. This is where downtime starts.

   ```bash
   sqlite3 /path/to/meshcore.db ".backup /path/to/snapshots/snapshot.db"
   sqlite3 /path/to/snapshots/snapshot.db "PRAGMA integrity_check;"      # ok
   ```

4. **Load with `-commit`.** The rehearsal already ran the dry run, so the real load commits at once. The container needs the snapshot, so mount its directory. Mount the directory rather than the file, and not read-only: the ETL opens the snapshot read-only, but SQLite may still create a `-shm` file beside a snapshot that was taken from a WAL-mode database. `-T` stops compose attaching a terminal so the output can be piped.

   ```bash
   docker compose run --rm --no-deps -T -v /path/to/snapshots:/snapshots \
     --entrypoint /app/corescope-etl prod -sqlite /snapshots/snapshot.db -commit 2>&1 | tee etl-commit.txt
   grep -iE "problem|mismatch|differs|unexplained" etl-commit.txt
   ```

   The report must show no unexplained differences and no `stored hash differs`, and the reconciliation must balance for every table. The load is one transaction, so a failure commits nothing, but it leaves dead space behind. Before you retry, recreate the database: drop it, create it again and run the migration (step 2) again. To run a dry run anyway (without `-commit`), do it in a database of its own, never in the one you will commit into.
5. **Give the planner statistics.** Without this the rollup plans a full scan of `observations` for every day.

   ```bash
   docker compose exec -T postgres psql -U corescope -d corescope -c 'VACUUM (ANALYZE)'
   ```

6. **Roll up and prune.** The analytics service does this on its own schedule once it runs. To have it finished, and validated, before go-live, run the same jobs once. Add `retention.packetDays` to `config.json` first; the prune deletes everything older.

   ```bash
   docker compose run --rm --no-deps analytics -config /app/data/config.json -once
   ```

   The rollup prints nothing until it finishes, and it holds the days it has finished if it stops, so run it again to resume. If the log says `packets skipped: rollup_state has no row yet`, the rollup failed or did not run and nothing was pruned.
7. **Validate.** The lifetime totals must survive the prune: the rollup tables hold history for rows that no longer exist.

   ```sql
   SELECT name, rolled_through, updated_at FROM rollup_state;
   SELECT min(last_seen), max(last_seen), count(*) FROM transmissions;
   SELECT sum(transmissions) AS transmissions, sum(observations) AS observations FROM packet_stats_hourly;
   ```

   Compare those totals and the row counts of `nodes`, `observers` and `observer_metrics` with the snapshot's counts and the ETL report, allowing for the rows the report lists as dropped, skipped or merged. A few transmissions older than `packetDays` remain by design: the prune keeps one whose `last_seen` is still inside the window, so judge the window by `min(last_seen)`.
8. **Go live.** Start everything and smoke test `/api/healthz`, `/api/stats`, a packet page, a node page and new packets arriving.

   ```bash
   docker compose up -d
   ```

9. **Keep the way back open** until the validation window closes: the frozen SQLite file and the rollback image. Delete any copies of the production config that you made while working.

### Rolling back

Before step 8 production has not changed: start the old release against the untouched SQLite file. After step 8, rolling back means starting the old release against the frozen SQLite file, and the packets that arrived in Postgres since are lost unless you export them first.
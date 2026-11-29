# analytics

The periodic database jobs, run as their own process beside the ingestor and the
server (supervised in the same image):

| Job | Default | What it does |
|---|---|---|
| Rollup | every hour | `RunHourlyRollup`: rebuilds the rollup tables for the whole window (`RollupWindowDays` days) and moves the watermark the prune waits for |
| Neighbors | every 15 minutes | `RunNeighborRollup`: rebuilds today's neighbor links (and yesterday's just after midnight UTC) so the stored links are at most one interval old |
| Node regions | every minute | refreshes `node_regions` from the latest adverts |
| Scope audit (1h, 24h) | every 5 minutes | `RefreshScopeAudit`: compares each repeater's declared regions with what it was seen forwarding, verifies unnameable regions against the repeater's own packets, and stores the result with its `computed_at` for `/api/scope-audit` |
| Scope audit (7d) | every hour | the same for the seven day window, which reads a week of hops |
| Retention | every 24 hours, and once at startup | deletes rows older than the `retention.*` windows: transmissions (`packetDays`, never past the rollup watermark), observer metrics and dropped packets (`metricsDays`, 30 by default) and the client tables (`clientRxDays`, `clientRxObsDays`, `clientRfDays`, `clientRegionsDays`). A window of 0 is off, except `metricsDays` and `observerDays`, which default to 30 and 14. `observerDays` (-1 keeps silent observers forever) hides an observer that has sent nothing for that long and deletes its metrics, and `observerPurgeDays` (off by default) deletes a hidden observer for good once no observation, metric or dropped packet names it, which is why it runs after the others. |

It reads the same `config.json` as the ingestor (`-config`, default `config.json`):

```json
{
  "db": { "connectionString": "postgres://..." },
  "geo_filter": { "bufferKm": 25 },
  "jobs": { "rollupInterval": "1h", "neighborInterval": "15m", "nodeRegionsInterval": "1m", "scopeAuditInterval": "5m", "scopeAuditWeekInterval": "1h", "retentionInterval": "24h" }
}
```

Every key under `jobs` is optional; a missing or non-positive value means the
default. `db` is also read from `$DATABASE_URL`, and `geo_filter.bufferKm` sets how
far outside the home regions a node still counts as home.

The service never migrates. It waits up to two minutes for the ingestor to apply
the migrations, then opens its own read-write pool. Every rebuild takes the shared
rollup advisory lock, so a second copy of the service, or a rollup still running
when the next tick arrives, skips that run and the next one catches up.

The packet prune never deletes a row whose hour the rollups have not made final,
so a stalled rollup keeps the raw rows and loses nothing. With this service
stopped nothing is pruned at all, and the tables grow until it runs again. A
one-shot run (`-once`) prunes last, after the rollup and the network history
backfill, which read the rows the prune would delete.

## Internal API

When `internalApi.listen` is set, analytics also serves a small HTTP API for the server (the server's database handle is read-only, so it cannot delete anything itself):

| Route | Auth | Purpose |
| --- | --- | --- |
| `POST /prune` | bearer token | Body `{"pubkeys":[...]}`: the nodes an admin confirmed in the geo-prune preview. Returns 202 `{"id":"..."}` and deletes in the background. An empty list finishes at once with 0 deleted. |
| `GET /prune/{id}` | bearer token | `{"id","state","deleted","requestedAt","completedAt","error"}` where state is `pending`, `done` or `error`. 404 for an id analytics does not know (it forgets requests on restart and after 24h). |
| `GET /healthz`, `GET /readyz` | none | 204 when the process is up. |

```json
"internalApi": { "listen": ":8081", "url": "http://analytics:8081", "token": "..." }
```

`token` can come from `INTERNAL_API_TOKEN` instead, which wins over the file. Analytics will not start with `listen` set and no token. Keep the port off any public network: it deletes nodes. The server answers 503 to a geo-prune confirm when analytics is down, and nothing is queued.

# Monitoring

CoreScope exposes Prometheus metrics from four places, each on a port of its own, and writes one JSON access-log line per request.

| Target | Port | Source |
| --- | --- | --- |
| `proxy` | 9180 | Caddy: request counts and latency by status and method (`caddy_http_*`) |
| `prod` (server) | 9101 | `corescope_http_*` by route template, `corescope_store_*`, `corescope_websocket_clients`, `corescope_build_info`, Go and process metrics |
| `ingestor` | 9102 | `corescope_ingest_*`: inserts, drops, write errors, per-MQTT-source connection state, watchdog, Go and process metrics |
| `analytics` | 9103 | `corescope_analytics_*`: job runs, durations, last success, rollup lag, prune requests, Go and process metrics |

None of these ports is behind cloudflared or the proxy's public port. Compose publishes them on `METRICS_BIND` (default `127.0.0.1`); set it to the server's WireGuard address when Prometheus runs elsewhere. Every port requires `Authorization: Bearer $TELEMETRY_TOKEN`.

## Access log

`docker compose logs -f proxy` prints one JSON object per request: status, duration, size, URI and the real client address (from `CF-Connecting-IP`, believed only from private peers). The `X-Api-Key`, `Authorization` and `Cookie` headers are redacted. Point Loki (Alloy, Promtail or the Docker driver) at the `corescope-proxy` container.

## Prometheus

```yaml
scrape_configs:
  - job_name: corescope
    scrape_interval: 30s
    authorization:
      credentials: <TELEMETRY_TOKEN>
    static_configs:
      - targets: ["10.8.0.1:9180"]
        labels: { service: proxy }
      - targets: ["10.8.0.1:9101"]
        labels: { service: server }
      - targets: ["10.8.0.1:9102"]
        labels: { service: ingestor }
      - targets: ["10.8.0.1:9103"]
        labels: { service: analytics }
```

## Alerts worth having

```yaml
groups:
  - name: corescope
    rules:
      - alert: IngestStalled
        expr: rate(corescope_ingest_transmissions_inserted_total[10m]) == 0
        for: 15m
      - alert: IngestWriteErrors
        expr: increase(corescope_ingest_write_errors_total[15m]) > 0
      - alert: MqttSourceDown
        expr: corescope_ingest_source_connected == 0
        for: 5m
      - alert: RollupStalled
        expr: time() - corescope_analytics_job_last_success_timestamp_seconds{task="rollup"} > 3 * 3600
      - alert: NeighborRollupStalled
        expr: time() - corescope_analytics_job_last_success_timestamp_seconds{task="neighbors"} > 3 * 900
      - alert: ServerErrors
        expr: sum(rate(corescope_http_requests_total{code=~"5.."}[5m])) > 0.1
      - alert: ScrapeTargetDown
        expr: up == 0
        for: 5m
```

The analytics metrics carry a `task` label (`rollup`, `neighbors`, `node_regions`) rather than `job`, which Prometheus reserves for the scrape config.

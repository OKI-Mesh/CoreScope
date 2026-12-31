# Deploy CoreScope

Pre-built images are published to GHCR for `linux/amd64` and `linux/arm64` (Raspberry Pi 4/5).

## Quick Start

```bash
git clone https://github.com/OKI-Mesh/CoreScope.git
cd CoreScope
cp .env.example .env     # set POSTGRES_PASSWORD, INTERNAL_API_TOKEN and TELEMETRY_TOKEN
docker compose up -d --build
```

The three required values are generated with `openssl rand -hex 24` (the password, letters and digits only) and `openssl rand -hex 32` (the two tokens). Compose refuses to start without them.

Open `http://localhost:3000`. There is no MQTT broker by default: either point `mqttSources` in `config.json` at your own broker, or add the bundled Mosquitto (see below).

## Services

Compose starts five containers. All but `postgres` and `proxy` run the one `corescope` image, each with its own entrypoint.

| Service | Role |
|---------|------|
| `postgres` | PostgreSQL 18 with PostGIS; data in the `pgdata` named volume |
| `ingestor` | Reads MQTT, writes packets to the database, applies schema migrations when it starts |
| `analytics` | The only other writer: hourly rollups, neighbor links, retention and the other scheduled jobs |
| `prod` | The web server and API. It only reads the database |
| `proxy` | Caddy in front of `prod`: JSON access log on stdout and Prometheus metrics. This is what `PROD_APP_BIND:PROD_APP_PORT` publishes |

The services talk over the compose network. The analytics API (port 8081, which can delete nodes) and the ingestor's stats API (port 8082) are not published and must not be reachable from a public network. Metrics ports (9101 to 9103 and 9180) are published on `METRICS_BIND`, 127.0.0.1 by default, and every one requires `TELEMETRY_TOKEN`. See [docs/monitoring.md](docs/monitoring.md).

## Image Tags

| Tag | Description |
|-----|-------------|
| `v3.4.1` | Pinned release (recommended for production) |
| `v3.4` | Latest patch in v3.4.x |
| `v3` | Latest minor+patch in v3.x |
| `latest` | Latest release tag |
| `edge` | Built from master — unstable, for testing |

`docker compose up -d --build` builds the image from your checkout and tags it `corescope:latest`, which the `ingestor`, `analytics` and `prod` services use. To run a published image instead, pull it, tag it as `corescope:latest` and start without `--build`:

```bash
docker pull ghcr.io/oki-mesh/corescope:v3.4.1
docker tag ghcr.io/oki-mesh/corescope:v3.4.1 corescope:latest
docker compose up -d
```

## Configuration

Compose reads `.env`. The settings that matter:

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_PASSWORD` | none, required | Password of the `corescope` database user. Letters and digits only |
| `INTERNAL_API_TOKEN` | none, required | Shared secret of the analytics and ingestor internal APIs |
| `TELEMETRY_TOKEN` | none, required | Bearer token for every `/metrics` endpoint |
| `PROD_APP_BIND` / `PROD_APP_PORT` | `127.0.0.1` / `3000` | Where the proxy listens on the host |
| `PROD_DATA_DIR` | `~/meshcore-data` | Host directory mounted at `/app/data` in every container |
| `METRICS_BIND` | `127.0.0.1` | Where the metrics ports are published |
| `COMPOSE_FILE` | `docker-compose.yml` | Add the Caddy and Mosquitto override files here |

For anything else, put a `config.json` in `PROD_DATA_DIR`. See `config.example.json` in the repo and the [configuration guide](docs/user-guide/configuration.md). With no `config.json` everything starts on defaults. If `config.json` sets `db.connectionString` it overrides the `DATABASE_URL` that compose provides, so leave that key out.

## Updating

```bash
git pull
docker compose up -d --build        # or: docker tag <new image> corescope:latest && docker compose up -d
```

Compose recreates the three corescope services together. The ingestor applies pending schema migrations when it starts and the server refuses to start until they are applied, so a release with a slow migration shows as `prod` restarting for a while. See [MIGRATIONS.md](MIGRATIONS.md) before updating across a release that carries one. Take a dump first (see Data).

## Data

App files live in `PROD_DATA_DIR` (`/app/data` in the containers):
- `config.json` — custom config (optional)
- `theme.json` — custom theme (optional)

**Database:** packets, nodes and the rollups live in Postgres (the `pgdata` volume), not in `/app/data`. Do not back it up by copying the volume's files while it runs.

**Backup:**

```bash
docker compose exec -T postgres pg_dump -U corescope --format=custom corescope > backup.dump
```

**Restore** into an empty database:

```bash
docker compose exec -T postgres createdb -U corescope corescope_restore
docker compose exec -T postgres pg_restore -U corescope -d corescope_restore < backup.dump
```

Rollup tables hold history for packets that retention has already deleted, so a dump is the only copy of it. Test a restore before you rely on it.

## TLS

Option A — **External reverse proxy or tunnel** (recommended): leave the default `PROD_APP_BIND=127.0.0.1` and point nginx, traefik, Cloudflare or cloudflared at `127.0.0.1:${PROD_APP_PORT}`. That port is the `proxy` container.

Option B — **Caddy serving TLS itself**: add `docker-compose.caddy.yml` to `COMPOSE_FILE`, write `caddy-config/Caddyfile` (it must `reverse_proxy prod:3000`; start from `docker/Caddyfile.compose` to keep the log and metrics blocks), and the proxy then publishes 80 and 443. The comments in that file list what else to change.

## MQTT

CoreScope subscribes to the brokers listed under `mqttSources` in `config.json`. To run a broker with it, add `docker-compose.mosquitto.yml` to `COMPOSE_FILE` and point the source at `mqtt://mosquitto:1883`. The comments in that file show the setting. Observers connect to `PROD_MQTT_PORT` (1883) on the host.

## Deploying a release

This repository builds and publishes the image and ships the reference `docker-compose.yml`. It does not deploy. The Ansible playbook `playbooks/deploy.yml` (role `corescope`) in the infrastructure repository owns every deployment, staging and production alike, and no one should run `docker compose` by hand on those hosts. What it relies on is listed in [Contract for deployers](docs/deployment.md#contract-for-deployers).

```bash
ansible-playbook playbooks/deploy.yml -e target=stage -e corescope_version=sha-<12 hex digits>
ansible-playbook playbooks/deploy.yml -e target=prod  -e corescope_version=v<major>.<minor>.<patch>
```

`corescope_version` is a published image tag: a release tag (`vX.Y.Z`, cut by CI on a master merge) or a `sha-` tag of a commit whose CI run is green. Every run of the playbook does this, in order:

1. Tags the running image as the rollback point, and keeps the newest few.
2. Takes a `pg_dump --format=custom` into `backups/` under the deploy directory before it changes anything, and stops if the dump fails. The newest few dumps are kept.
3. Pulls the image, applies the schema migration, recreates the services together and waits for their health checks.
4. If the new release does not come up healthy, points the tag back at the rollback image. It rolls back the images, not the schema: when the schema is the cause, restore the dump it names.

The things a deployer owns and this repository does not decide:

- **Volume names.** The Postgres data lives in the volume named `corescope_pgdata`. The name is fixed in the compose file so that a different deploy directory or compose project name cannot start an empty database next to the real one.
- **Postgres tuning.** `corescope_postgres_settings` in the playbook variables holds the server settings (`shared_buffers`, `work_mem`, `max_wal_size` and the rest), sized per host. `corescope_postgres_shm_size` sets the container's shared memory and must be larger than `shared_buffers`. The memory limits of the services are set the same way, per host.
- **Staging runs on Postgres too.** The stage host runs the same compose stack and the same playbook with `-e target=stage`, loaded from a copy of production through `cmd/etl`. Do not test a release against SQLite.
- **Secrets.** The database password, the tokens, the API key and the channel keys live in the playbook's `ansible-vault` files. They are never in this repository.

The one-time move from SQLite is the cutover in [docs/database.md](docs/database.md#moving-from-sqlite), rehearsed with [docs/postgres-cutover-rehearsal.md](docs/postgres-cutover-rehearsal.md). No deploy should run on production before it is done.

Write migrations so the previous release still runs against them (add, do not drop or rename) for one release. That is what makes an image rollback safe.

## Coming from `manage.sh` or the single container

`manage.sh` and `docker-compose.example.yml` are gone, and the compose file no longer runs everything in one container. (The image still has the old supervisord entrypoint, which starts Caddy, Mosquitto and every process in one container, but it needs a Postgres to talk to and the compose file above is the documented setup.) Your `config.json` and `theme.json` in `PROD_DATA_DIR` still work. Your packets do not move by themselves: the SQLite database is converted into Postgres once, with `cmd/etl`, as described in [docs/database.md](docs/database.md#moving-from-sqlite).

## Staging VM — disk-usage monitor & cleanup (#1684)

The staging VM ran out of disk during a hot-patch (#1684). To prevent
repeats, two scripts live in `scripts/staging/`:

- `disk-monitor.sh <mount>` — reads `df -P`, classifies usage against
  `<80 ok / >=80 warn / >=90 error / >=95 alert`, emits to stderr +
  journald (via `logger`). Returns non-zero on `error|alert` so
  systemd surfaces the unit as failed.
- `disk-cleanup.sh` — removes `/tmp` snapshot files (`*.db`,
  `staging-snap.*`, `cs-*`, `node-compile-cache`) older than 7 days
  and runs `docker builder prune` + `docker image prune` with
  `--filter "until=72h" --filter "label!=keep"`. Set
  `CORESCOPE_CLEANUP_DRY_RUN=1` to log without deleting.

### Install on the staging host

SSH to `<STAGING_HOST>` as the staging operator user and:

```bash
sudo install -m 0755 scripts/staging/disk-monitor.sh  /usr/local/bin/corescope-disk-monitor
sudo install -m 0755 scripts/staging/disk-cleanup.sh  /usr/local/bin/corescope-disk-cleanup

# 15-minute monitor
sudo tee /etc/systemd/system/corescope-disk-monitor.service >/dev/null <<'UNIT'
[Unit]
Description=CoreScope staging disk-usage monitor (issue #1684)
[Service]
Type=oneshot
ExecStart=/usr/local/bin/corescope-disk-monitor /
UNIT

sudo tee /etc/systemd/system/corescope-disk-monitor.timer >/dev/null <<'UNIT'
[Unit]
Description=Run CoreScope disk-usage monitor every 15 minutes
[Timer]
OnBootSec=5min
OnUnitActiveSec=15min
Unit=corescope-disk-monitor.service
[Install]
WantedBy=timers.target
UNIT

# Daily cleanup at 03:30 local
sudo tee /etc/systemd/system/corescope-disk-cleanup.service >/dev/null <<'UNIT'
[Unit]
Description=CoreScope staging disk cleanup (issue #1684)
[Service]
Type=oneshot
ExecStart=/usr/local/bin/corescope-disk-cleanup
UNIT

sudo tee /etc/systemd/system/corescope-disk-cleanup.timer >/dev/null <<'UNIT'
[Unit]
Description=Run CoreScope disk cleanup daily at off-peak
[Timer]
OnCalendar=*-*-* 03:30:00
Persistent=true
Unit=corescope-disk-cleanup.service
[Install]
WantedBy=timers.target
UNIT

sudo systemctl daemon-reload
sudo systemctl enable --now corescope-disk-monitor.timer corescope-disk-cleanup.timer
```

`<STAGING_HOST>` is the staging VM hostname/IP — operator supplies it,
not committed to the repo.

### Inspecting alerts

```bash
journalctl -t corescope-disk-monitor   --since '-1d'
journalctl -t corescope-disk-cleanup   --since '-7d'
systemctl list-timers | grep corescope-disk
```

`logger` priorities map: `ok→info`, `warn→warning`, `error→err`,
`alert→alert` (syslog severity 1, the highest level). Wire
`journalctl -p alert ...` to whatever ops channel the operator
prefers; use `-p err` to also catch the `error` tier.

### Notes on `staging-snap.db` root cause (#1684 phase 3)

`grep -rn staging-snap.db cmd/ public/ scripts/` returns **zero**
hits in the repo. The 4.4 GB orphan was a manual debugging artifact,
not produced by any committed code. The `disk-cleanup.sh` retention
rule (anything matching `staging-snap.*` in `/tmp` older than 7 days)
prevents recurrence without needing source-side TTL changes.

If a future feature legitimately needs persistent snapshot DBs, put
them under `/var/lib/corescope/snapshots/` with explicit rotation —
not in `/tmp`, which is ephemeral by definition.
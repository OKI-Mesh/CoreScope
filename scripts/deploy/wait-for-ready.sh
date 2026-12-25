#!/usr/bin/env bash
# wait-for-ready.sh: wait for a freshly (re)created CoreScope container to be
# ready, with NO startup deadline.
#
# Why no deadline (#127, #261, #262): CoreScope's cold start grows with the
# database. Prod took ~3 min at 8 GB (Sep 2026) and ~9 min at 50.9 GB
# (Dec 2026). Every fixed window we set (120 s, 300 s) went stale as the data
# grew and failed healthy starts: v0.3.9 was rolled back from a start that was
# fine, and the rollback was then reported unhealthy for the same reason.
#
# So this does not guess how long a start takes. It waits until READY_CMD
# succeeds, and fails fast only on evidence that the start has failed:
#   - the container exits, dies or disappears
#   - Docker restarts the container (RestartCount rises)
#   - supervisord inside it logs a crashed program ("exited: corescope-...")
# "unhealthy" from the container's own healthcheck is NOT a failure here: it
# has no start period, so it reads unhealthy for the whole cold start.
#
# MAX_WAIT is a hang guard only (default 3600 s). It stops a job whose
# container stays alive but never becomes ready from holding the runner for
# hours. It is not a startup estimate. Do not tune it down to one.
#
# Usage: wait-for-ready.sh <container> <ready-command>
#   <ready-command> runs with `sh -c`; exit 0 means ready.
# Env:   MAX_WAIT (s, default 3600), POLL (s, default 5),
#        PROGRESS_EVERY (s, default 60)
# Exit:  0 ready, 1 failed (reason and last 100 log lines printed), 2 usage.

set -u

if [ $# -ne 2 ]; then
  echo "usage: $0 <container> <ready-command>" >&2
  exit 2
fi
container="$1"
ready_cmd="$2"
max_wait="${MAX_WAIT:-3600}"
poll="${POLL:-5}"
progress_every="${PROGRESS_EVERY:-60}"

fail() {
  echo "❌ $container: $*"
  docker logs "$container" --tail 100 2>&1 || true
  exit 1
}

# Baselines from the container as it is now, so a restart or a crash that
# happens after this point is detected, and history from before it is not.
restarts0="$(docker inspect "$container" --format '{{.RestartCount}}' 2>/dev/null)" ||
  fail "container not found"
started_at="$(docker inspect "$container" --format '{{.State.StartedAt}}' 2>/dev/null)"
# Never started yet (or unreadable): read the container's whole log.
[ -n "$started_at" ] || started_at="0001-01-01T00:00:00Z"

start=$(date +%s)
last_progress=-1
while :; do
  elapsed=$(( $(date +%s) - start ))

  if sh -c "$ready_cmd" >/dev/null 2>&1; then
    echo "✅ $container ready after ${elapsed}s"
    exit 0
  fi

  state="$(docker inspect "$container" \
    --format '{{.State.Status}} {{.RestartCount}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
    2>/dev/null)" || state="missing $restarts0 none"
  # shellcheck disable=SC2086 # deliberate word split into three fields
  set -- $state
  status="$1" restarts="$2" health="$3"

  case "$status" in
    exited|dead|missing|removing) fail "container is $status after ${elapsed}s" ;;
  esac
  if [ "$restarts" -gt "$restarts0" ]; then
    fail "container restarted ($restarts0 -> $restarts) after ${elapsed}s"
  fi
  crash="$(docker logs --since "$started_at" "$container" 2>&1 | grep -m 5 'exited: corescope-')"
  if [ -n "$crash" ]; then
    fail "a CoreScope process crashed inside the container after ${elapsed}s:
$crash"
  fi

  if [ $(( elapsed / progress_every )) -ne "$last_progress" ]; then
    last_progress=$(( elapsed / progress_every ))
    echo "${elapsed}s: $container $status, health=$health, still starting (no deadline; fails on exit, restart or crash)"
  fi

  if [ "$elapsed" -ge "$max_wait" ]; then
    fail "hang guard: alive but not ready after ${elapsed}s (MAX_WAIT=$max_wait). This is not a startup deadline; look at why it never became ready."
  fi
  sleep "$poll"
done

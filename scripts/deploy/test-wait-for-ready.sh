#!/usr/bin/env bash
# test-wait-for-ready.sh: unit tests for scripts/deploy/wait-for-ready.sh
# (#127). Pure bash: a fake `docker` on PATH plays back a scripted container,
# one state per poll.
#
# Run: bash scripts/deploy/test-wait-for-ready.sh
# Exits non-zero if any case fails.

set -u

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
WAIT="$SCRIPT_DIR/wait-for-ready.sh"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# Fake docker. State lives in $FAKE: `polls` counts readiness probes, and each
# line N of `states` ("status restarts health") is the state on poll N (the
# last line repeats). `crash_at` = poll from which logs carry a crash line;
# `ready_at` = poll from which the ready probe succeeds.
mkdir -p "$WORK/bin"
cat > "$WORK/bin/docker" <<'FAKE'
#!/usr/bin/env bash
n=$(cat "$FAKE/polls" 2>/dev/null || echo 0)
state=$(sed -n "$((n + 1))p" "$FAKE/states"); [ -n "$state" ] || state=$(tail -n 1 "$FAKE/states")
set -- "$@"
case "$1" in
  inspect)
    fmt="${*: -1}"
    case "$fmt" in
      '{{.RestartCount}}') echo "$state" | awk '{print $2}' ;;
      '{{.State.StartedAt}}') echo "2026-12-25T22:00:00Z" ;;
      *) [ "$(echo "$state" | awk '{print $1}')" = missing ] && exit 1; echo "$state" ;;
    esac ;;
  logs)
    echo "INFO spawned: 'corescope-server' with pid 17"
    crash_at=$(cat "$FAKE/crash_at" 2>/dev/null || echo 0)
    if [ "$crash_at" -gt 0 ] && [ "$n" -ge "$crash_at" ]; then
      echo "INFO exited: corescope-server (exit status 2; not expected)"
    fi ;;
esac
FAKE
chmod +x "$WORK/bin/docker"

# The ready probe: counts polls, succeeds from poll `ready_at` on.
cat > "$WORK/bin/probe" <<'PROBE'
#!/usr/bin/env bash
n=$(( $(cat "$FAKE/polls" 2>/dev/null || echo 0) + 1 ))
echo "$n" > "$FAKE/polls"
ready_at=$(cat "$FAKE/ready_at" 2>/dev/null || echo 0)
[ "$ready_at" -gt 0 ] && [ "$n" -ge "$ready_at" ]
PROBE
chmod +x "$WORK/bin/probe"

PASS=0
FAIL=0

# run_case <label> <want-exit> <want-output-substring> <states> [ready_at] [crash_at] [max_wait]
run_case() {
  local label="$1" want_rc="$2" want_out="$3" states="$4"
  local ready_at="${5:-0}" crash_at="${6:-0}" max_wait="${7:-3600}"
  export FAKE="$WORK/$label"
  mkdir -p "$FAKE"
  printf '%b\n' "$states" > "$FAKE/states"
  echo "$ready_at" > "$FAKE/ready_at"
  echo "$crash_at" > "$FAKE/crash_at"
  local out rc
  out="$(PATH="$WORK/bin:$PATH" POLL=0 PROGRESS_EVERY=1 MAX_WAIT="$max_wait" \
    bash "$WAIT" corescope probe 2>&1)"
  rc=$?
  if [ "$rc" = "$want_rc" ] && [[ "$out" == *"$want_out"* ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: $label: want exit $want_rc with '$want_out', got exit $rc:" >&2
    echo "$out" | sed 's/^/    /' >&2
  fi
}

# A long cold start: unhealthy for many polls, then ready. No deadline cuts it
# off. This is the v0.3.9 case that the 300 s window rolled back.
run_case long_cold_start 0 "ready after" "running 0 starting\nrunning 0 unhealthy" 200

# Already ready on the first poll.
run_case ready_now 0 "ready after" "running 0 healthy" 1

# The container exits during start: fail fast, long before any ready poll.
run_case exits 1 "container is exited" "running 0 starting\nrunning 0 starting\nexited 0 none" 200

# The container disappears.
run_case missing 1 "container is missing" "running 0 starting\nmissing 0 none" 200

# Docker restarts the container.
run_case restarted 1 "container restarted (0 -> 1)" "running 0 starting\nrunning 1 starting" 200

# A restart count that was already non-zero before the wait is not a failure.
run_case old_restarts_ok 0 "ready after" "running 4 unhealthy" 5

# supervisord logs a crashed CoreScope process while the container lives on.
run_case process_crash 1 "crashed inside the container" "running 0 unhealthy" 200 3

# Alive but never ready: only the hang guard stops it, and it says so.
run_case hang_guard 1 "hang guard" "running 0 unhealthy" 0 0 0

# Usage error.
out="$(bash "$WAIT" only-one-arg 2>&1)"; rc=$?
if [ "$rc" = 2 ]; then PASS=$((PASS + 1)); else FAIL=$((FAIL + 1)); echo "FAIL: usage: got exit $rc" >&2; fi

echo "wait-for-ready: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]

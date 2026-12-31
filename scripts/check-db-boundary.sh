#!/usr/bin/env bash
# check-db-boundary.sh — enforce who may talk to Postgres, and how.
#
#   R1  cmd/ (except cmd/etl) must not import pgx or internal/database/pgdb.
#       Services go through internal/database; connections come from internal/dbconn.
#   R2  internal/ packages other than internal/database and internal/dbconn must
#       not import pgx or pgdb. Domain packages are leaves with no database access.
#   R3  internal/database (non-test files) must not create connections or run
#       transactions: no pgxpool, pgconn or pgx stdlib imports, no sql.Open, no
#       Begin/BeginFunc. Pools live in internal/dbconn, transactions in pgdb.
#   R4  pgxpool.New* may only appear in internal/dbconn, cmd/etl and the test
#       harness internal/database/pgtest (its admin pool creates test databases).
#
# cmd/etl is exempt: it is a one-shot SQLite-to-Postgres loader that needs raw SQL.
# pgtype conversions and pgx.ErrNoRows in internal/database are allowed.
#
# Known violations that are not fixed yet are listed in
# scripts/check-db-boundary.allowlist.txt as "<rule> <file>". The check fails on
# any violation that is not listed, and on any listed entry that no longer
# violates, so the list only ever shrinks.
#
# Usage: scripts/check-db-boundary.sh        (run from anywhere)

set -u
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)" || exit 2
cd "$root" || exit 2
allowlist="scripts/check-db-boundary.allowlist.txt"

pgx_import='^[[:space:]]*([A-Za-z_.]+[[:space:]]+)?"github.com/jackc/pgx/'
pgdb_import='^[[:space:]]*([A-Za-z_.]+[[:space:]]+)?"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"'

found="$(mktemp)"
trap 'rm -f "$found"' EXIT

# record RULE PATTERN FILE... — one "RULE file" line per file that matches.
record() {
  local rule="$1" pattern="$2"; shift 2
  [ "$#" -gt 0 ] || return 0
  grep -lE "$pattern" "$@" 2>/dev/null | sed "s|^|$rule |" >>"$found"
}

mapfile -t cmd_files < <(find cmd -name '*.go' -not -path 'cmd/etl/*' | sort)
mapfile -t internal_files < <(find internal -name '*.go' \
  -not -path 'internal/database/*' -not -path 'internal/dbconn/*' | sort)
mapfile -t database_files < <(find internal/database -maxdepth 1 -name '*.go' -not -name '*_test.go' | sort)
mapfile -t pool_files < <(find cmd internal -name '*.go' -not -name '*_test.go' \
  -not -path 'cmd/etl/*' -not -path 'internal/dbconn/*' -not -path 'internal/database/pgtest/*' | sort)

record R1 "$pgx_import|$pgdb_import" "${cmd_files[@]}"
record R2 "$pgx_import|$pgdb_import" "${internal_files[@]}"
for pkg in pgxpool pgconn stdlib; do
  record R3 "^[[:space:]]*([A-Za-z_.]+[[:space:]]+)?\"github.com/jackc/pgx/v5/$pkg\"" "${database_files[@]}"
done
record R3 '\bsql\.Open\(|\.BeginFunc\(|\.Begin\(' "${database_files[@]}"
record R4 '\bpgxpool\.New' "${pool_files[@]}"

sort -u -o "$found" "$found"
expected="$(grep -vE '^[[:space:]]*(#|$)' "$allowlist" 2>/dev/null | sort -u)"

new="$(comm -23 "$found" <(printf '%s\n' "$expected" | sed '/^$/d'))"
stale="$(comm -13 "$found" <(printf '%s\n' "$expected" | sed '/^$/d'))"

status=0
if [ -n "$new" ]; then
  echo "check-db-boundary: violations:" >&2
  while read -r rule file; do
    echo "  $rule $file" >&2
    grep -nE "$pgx_import|$pgdb_import|sql\.Open\(|\.BeginFunc\(|\.Begin\(|pgxpool\.New" "$file" | sed 's/^/      /' >&2
  done <<<"$new"
  echo "Run database access through internal/database, and open connections in internal/dbconn." >&2
  status=1
fi
if [ -n "$stale" ]; then
  echo "check-db-boundary: these allowlist entries no longer violate; remove them from $allowlist:" >&2
  echo "$stale" | sed 's/^/  /' >&2
  status=1
fi
[ "$status" -eq 0 ] && echo "check-db-boundary: ok"
exit "$status"

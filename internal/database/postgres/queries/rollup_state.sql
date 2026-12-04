-- Rollup bookkeeping (migration 00001, "Hourly rollups"): the watermark, the
-- lock that keeps two runners apart, and the lookup that seeds a fresh install.

-- name: GetRollupWatermark :one
-- rolled_through: every hour before it is final in the rollup tables.
SELECT rolled_through FROM rollup_state WHERE name = @name::text;

-- name: RaiseRollupWatermark :exec
-- Creates the row or moves it forward. It never moves back: a stale caller
-- cannot make final hours provisional again.
INSERT INTO rollup_state (name, rolled_through, updated_at)
VALUES (@name::text, @rolled_through::timestamptz, now())
ON CONFLICT (name) DO UPDATE SET
    rolled_through = GREATEST(rollup_state.rolled_through, EXCLUDED.rolled_through),
    updated_at     = now();

-- name: OldestTransmissionTime :one
-- No row when there are no transmissions.
SELECT first_seen FROM transmissions ORDER BY first_seen LIMIT 1;

-- name: TryRollupXactLock :one
-- A transaction-level advisory lock: Postgres releases it when the transaction
-- ends, so no connection has to be held or cleaned up.
SELECT pg_try_advisory_xact_lock(@key::bigint)::boolean AS locked;

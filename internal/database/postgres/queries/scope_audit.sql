-- name: DeleteScopeAudit :exec
-- Removes a window's audit and, by cascade, its repeaters, undeclared regions
-- and evidence.
DELETE FROM scope_audits WHERE lookback = sqlc.arg(lookback)::text;

-- name: InsertScopeAudit :exec
INSERT INTO scope_audits (lookback, computed_at, since, verification_truncated, verification_failed)
VALUES (sqlc.arg(lookback)::text, sqlc.arg(computed_at)::timestamptz, sqlc.arg(since)::timestamptz,
        sqlc.arg(verification_truncated)::boolean, sqlc.arg(verification_failed)::boolean);

-- name: InsertScopeAuditRepeater :exec
INSERT INTO scope_audit_repeaters (lookback, target, declared_at, regions, declared_truncated, not_observed,
                                   unscoped_packets, ambiguous_hops, unmatched_packets, unmatched_sampled)
VALUES (sqlc.arg(lookback)::text, sqlc.arg(target)::text, sqlc.arg(declared_at)::timestamptz, sqlc.arg(regions)::text[],
        sqlc.arg(declared_truncated)::boolean, sqlc.arg(not_observed)::text[], sqlc.arg(unscoped_packets)::bigint,
        sqlc.arg(ambiguous_hops)::bigint, sqlc.arg(unmatched_packets)::bigint, sqlc.arg(unmatched_sampled)::bigint);

-- name: InsertScopeAuditUndeclared :exec
INSERT INTO scope_audit_undeclared (lookback, target, scope, packets, first_seen, last_seen)
VALUES (sqlc.arg(lookback)::text, sqlc.arg(target)::text, sqlc.arg(scope)::text, sqlc.arg(packets)::bigint,
        sqlc.arg(first_seen)::timestamptz, sqlc.arg(last_seen)::timestamptz);

-- name: InsertScopeAuditEvidence :exec
INSERT INTO scope_audit_evidence (lookback, target, region, packets)
VALUES (sqlc.arg(lookback)::text, sqlc.arg(target)::text, sqlc.arg(region)::text, sqlc.arg(packets)::bigint);

-- name: GetScopeAudit :one
SELECT lookback, computed_at, since, verification_truncated, verification_failed
FROM scope_audits WHERE lookback = sqlc.arg(lookback)::text;

-- name: ListScopeAuditRepeaters :many
SELECT target, declared_at, regions::text[] AS regions, declared_truncated, not_observed::text[] AS not_observed,
       unscoped_packets, ambiguous_hops, unmatched_packets, unmatched_sampled
FROM scope_audit_repeaters WHERE lookback = sqlc.arg(lookback)::text
ORDER BY target;

-- name: ListScopeAuditUndeclared :many
SELECT target, scope, packets, first_seen, last_seen
FROM scope_audit_undeclared WHERE lookback = sqlc.arg(lookback)::text
ORDER BY target, scope;

-- name: ListScopeAuditEvidence :many
SELECT target, region, packets
FROM scope_audit_evidence WHERE lookback = sqlc.arg(lookback)::text
ORDER BY target, region;

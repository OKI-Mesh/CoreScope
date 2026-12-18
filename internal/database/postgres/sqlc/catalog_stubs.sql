-- Read by sqlc only. It is never run, and it is not a migration.
--
-- sqlc's built-in Postgres catalog does not know these system views, so the
-- stats queries in queries/stats.sql would fail to generate. Each stub lists only
-- the columns those queries read, with the types Postgres gives them.

-- Postgres 17 and later (before that, these counters were in pg_stat_bgwriter).
CREATE VIEW pg_stat_checkpointer AS
SELECT 0::bigint AS num_timed,
       0::bigint AS num_requested,
       0::bigint AS buffers_written;

CREATE VIEW pg_stat_user_tables AS
SELECT 0::bigint AS n_dead_tup;

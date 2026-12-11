package pgdb

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// This file is written by hand. sqlc generate does not touch it.
//
// These run a query whose text is built per request, which sqlc cannot express:
// the packet list, whose filters (type, route, node, observers, region, channel,
// time bounds) combine in any way. Every value still travels as a numbered
// argument; only clause text is spliced into the SQL, and it comes from the
// caller's fixed clause templates, never from request input.

// QueryRows runs sql and scans each row into a T by column name.
func QueryRows[T any](ctx context.Context, q *Queries, sql string, args ...any) ([]T, error) {
	rows, err := q.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[T])
}

// QueryColumn runs sql and scans its single column into a []T.
func QueryColumn[T any](ctx context.Context, q *Queries, sql string, args ...any) ([]T, error) {
	rows, err := q.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[T])
}

// QueryValue runs sql and scans its single row and column into a T.
func QueryValue[T any](ctx context.Context, q *Queries, sql string, args ...any) (T, error) {
	var v T
	err := q.db.QueryRow(ctx, sql, args...).Scan(&v)
	return v, err
}

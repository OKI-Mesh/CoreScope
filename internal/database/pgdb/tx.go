package pgdb

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// beginner is what a connection pool, a connection and a transaction (as a
// savepoint) all offer.
type beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// InTx runs fn in one transaction. The Queries passed to fn are bound to it, so
// every query runs inside it. The transaction commits if fn returns nil and
// rolls back on an error or a panic. q must have been built from something that
// can begin a transaction, which a pool is.
//
// This file is written by hand. sqlc generate does not touch it: it only
// rewrites the files it generates.
func (q *Queries) InTx(ctx context.Context, fn func(q *Queries) error) error {
	b, ok := q.db.(beginner)
	if !ok {
		panic("pgdb: InTx needs Queries built from a pool or connection")
	}
	return pgx.BeginFunc(ctx, b, func(tx pgx.Tx) error {
		return fn(q.WithTx(tx))
	})
}

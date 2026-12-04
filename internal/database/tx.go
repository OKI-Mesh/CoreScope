package database

import (
	"context"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
)

// inTx runs fn in one transaction. tx is a *DB whose queries are bound to that
// transaction, so every existing method works inside it unchanged. It commits
// if fn returns nil and rolls back on an error or a panic.
func (db *DB) inTx(ctx context.Context, fn func(tx *DB) error) error {
	return db.q.InTx(ctx, func(q *pgdb.Queries) error {
		return fn(&DB{q: q}) // no conn: a method that reaches for the connection fails loudly
	})
}

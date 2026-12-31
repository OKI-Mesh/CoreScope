package pgdb

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// sqlstateInsufficientPrivilege is the code Postgres returns when the role may
// not call a function such as pg_ls_waldir().
const sqlstateInsufficientPrivilege = "42501"

// WALSizeBytes returns the total size of the WAL directory, or nil, not an
// error, when the role is not allowed to list it. It is written by hand because
// sqlc has no way to say "treat this SQLSTATE as unknown".
func (q *Queries) WALSizeBytes(ctx context.Context) (*int64, error) {
	size, err := q.GetWALSizeBytes(ctx)
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		return &size, nil
	case errors.As(err, &pgErr) && pgErr.Code == sqlstateInsufficientPrivilege:
		return nil, nil
	default:
		return nil, err
	}
}

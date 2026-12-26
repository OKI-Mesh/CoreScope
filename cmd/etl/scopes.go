package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// loadScopes adds a row to scopes for every region name the loaded transmissions
// carry, with the first and last time one was seen. It runs after the
// transmissions are copied, which the deferred scope_name reference allows, and
// it replaces the pass the rollup used to make over the same rows.
func loadScopes(ctx context.Context, tx pgx.Tx, report *Report) error {
	tag, err := tx.Exec(ctx, `INSERT INTO scopes (scope_name, first_seen, last_seen)
		SELECT scope_name, min(first_seen), max(first_seen) FROM transmissions
		WHERE scope_name IS NOT NULL GROUP BY scope_name`)
	if err != nil {
		return fmt.Errorf("load scopes: %w", err)
	}
	report.Add("scopes: loaded", tag.RowsAffected())
	if _, err := tx.Exec(ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		return fmt.Errorf("check the scope references: %w", err)
	}
	return nil
}

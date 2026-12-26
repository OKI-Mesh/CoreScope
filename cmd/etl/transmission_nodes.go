package main

import (
	"context"
	"fmt"

	"github.com/OKI-Mesh/CoreScope/internal/decoder"
	"github.com/jackc/pgx/v5"
)

// nodeKeyPage is how many transmissions are read back and keyed at a time.
const nodeKeyPage = 20000

// loadTransmissionNodes writes one transmission_nodes row per node key each
// loaded transmission names. It reads decoded_json back from the target, so the
// keys come from exactly what was stored, and pages by id so no table is ever
// held whole in memory. A key with no node row is kept (the table has no
// foreign key to nodes).
func loadTransmissionNodes(ctx context.Context, tx pgx.Tx, report *Report) error {
	var after int64
	withKeys := int64(0)
	for {
		rows, err := tx.Query(ctx,
			`SELECT id, decoded_json FROM transmissions WHERE id > $1 AND decoded_json IS NOT NULL ORDER BY id LIMIT $2`,
			after, nodeKeyPage)
		if err != nil {
			return fmt.Errorf("read decoded_json for node keys: %w", err)
		}
		var page [][]any
		var read int
		for rows.Next() {
			var id int64
			var decodedJSON string
			if err := rows.Scan(&id, &decodedJSON); err != nil {
				rows.Close()
				return fmt.Errorf("scan decoded_json: %w", err)
			}
			read++
			after = id
			keys, err := decoder.ParseNodeKeys(decodedJSON)
			if err != nil {
				report.Problem("transmission_nodes: decoded_json does not parse, no keys", fmt.Sprintf("transmission %d: %v", id, err))
				continue
			}
			if len(keys) > 0 {
				withKeys++
			}
			for _, key := range keys {
				page = append(page, []any{id, key})
			}
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("read decoded_json for node keys: %w", err)
		}
		rows.Close()

		if len(page) > 0 {
			if err := copyRows(ctx, tx, "transmission_nodes", []string{"transmission_id", "pubkey"}, page); err != nil {
				return err
			}
			report.Add("transmission_nodes: loaded", int64(len(page)))
		}
		if read < nodeKeyPage {
			break
		}
	}
	report.Add("transmissions: with node keys", withKeys)
	report.Add("transmissions: without node keys", report.Count("transmissions: loaded")-withKeys)
	return nil
}

package main

import (
	"log"

	"github.com/OKI-Mesh/CoreScope/internal/database"
)

// warnIfRetentionIsShort logs when retention.packetDays is not longer than the
// rollup window: the watermark then binds the prune on every run and raw rows
// stay up to a day longer than configured.
func warnIfRetentionIsShort(packetDays int) {
	if packetDays > 0 && packetDays <= database.RollupWindowDays {
		log.Printf("[rollup] WARN: retention.packetDays=%d is not longer than the %d-day rollup window; raw rows will be kept until their hours are final",
			packetDays, database.RollupWindowDays)
	}
}

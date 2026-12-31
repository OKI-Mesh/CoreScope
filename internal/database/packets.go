package database

import (
	"context"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
)

// RecordPacket stores one copy of a packet as one observer heard it: the
// transmission (with the advertising node it names) and the observation, in a
// single transaction. When either write fails, neither is kept, so a packet is
// never left stored without the observation that explains it and the caller can
// retry the whole copy. obs.TransmissionID is filled in from the transmission.
//
// isNew is true when the transmission was not stored yet; inserted is true when
// the observation was not stored yet.
func (db *DB) RecordPacket(ctx context.Context, in transmissions.Input, obs transmissions.ObservationInput, hops []string, resolved []*string, rxTime time.Time) (txID int64, isNew, inserted bool, err error) {
	err = db.inTx(ctx, func(tx *DB) error {
		var err error
		txID, isNew, err = tx.CreateOrUpdateTransmission(ctx, in, rxTime)
		if err != nil {
			return err
		}
		obs.TransmissionID = txID
		_, inserted, err = tx.InsertObservationWithHops(ctx, obs, hops, resolved)
		return err
	})
	if err != nil {
		return 0, false, false, err
	}
	return txID, isNew, inserted, nil
}

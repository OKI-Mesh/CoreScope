package main

// pruneBatchTransmissions bounds how many transmissions (and their child
// observations) one prune transaction deletes before it commits.
//
// Batching keeps each transaction small: it bounds the WAL written per commit,
// how long the deleted rows stay locked, and how much dead space autovacuum has
// to clean up at once, so a retention-day-sized delete is never one long
// transaction.
//
// The bound is on transmissions, but the work scales with the rows actually
// deleted, and each transmission carries an unbounded number of observations.
// At ~16 observations per transmission a batch is ~4k row deletes; an instance
// with a denser observation ratio gets a proportionally larger transaction from
// the same batch size. 250 also keeps the commit count low (a 16k-transmission
// day is 64 transactions, not 16k).
const pruneBatchTransmissions = 250

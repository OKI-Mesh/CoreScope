package main

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5"
)

// packetKey is the packet_stats_hourly grain: the UTC hour of a transmission's
// first_seen plus the dimensions a lifetime query slices by. scope is nil for
// an unscoped transmission.
type packetKey struct {
	hour        time.Time
	payloadType int64
	routeType   int64
	scope       string
	scoped      bool
	hashSize    int // 0 when the frame has no readable path hash size
	version     int64
}

func (k packetKey) hashSizeValue() *int64 {
	if k.hashSize == 0 {
		return nil
	}
	size := int64(k.hashSize)
	return &size
}

func (k packetKey) scopeName() *string {
	if !k.scoped {
		return nil
	}
	name := k.scope
	return &name
}

type packetCounts struct {
	transmissions int64
	observations  int64
	bytes         int64
}

type channelKey struct {
	hour      time.Time
	hash      string
	encrypted bool
}

type observerHour struct {
	hour     time.Time
	observer int64
}

// measurement is a count, sum, minimum and maximum over the observations that
// carry the value. An empty measurement stores NULL for the three statistics.
type measurement struct {
	count    int64
	sum      float64
	min, max float64
}

func (m *measurement) add(v float64) {
	if m.count == 0 {
		m.min, m.max = v, v
	} else {
		m.min, m.max = math.Min(m.min, v), math.Max(m.max, v)
	}
	m.count++
	m.sum += v
}

// stats returns the sum, minimum and maximum, all nil when nothing was measured.
func (m measurement) stats() (sum, min, max *float64) {
	if m.count == 0 {
		return nil, nil, nil
	}
	return &m.sum, &m.min, &m.max
}

type observerTotals struct {
	observations int64
	snr, rssi    measurement
}

// Rollups accumulates the three hourly rollup tables (migration 00001, "Hourly
// rollups") from every transmission and observation the load reads, including
// the ones the cutoff excludes. A transmission and all of its observations
// count in the UTC hour of the transmission's first_seen.
type Rollups struct {
	index     map[packetKey]int32
	buckets   []packetKey
	packets   []packetCounts
	observers map[observerHour]*observerTotals
	channels  map[channelKey]int64
}

func newRollups() *Rollups {
	return &Rollups{
		index:     map[packetKey]int32{},
		observers: map[observerHour]*observerTotals{},
		channels:  map[channelKey]int64{},
	}
}

// AddTransmission counts one transmission and returns the bucket its
// observations are counted in (see AddObservation). channel is the stored
// channel hash after the enc_ prefix was stripped, nil for none. frame supplies
// the path hash size and the byte count.
func (r *Rollups) AddTransmission(firstSeen time.Time, payloadType, routeType, payloadVersion int64, scope *string, channel *string, encrypted bool, frame types.RawFrame) int32 {
	key := packetKey{hour: utcHour(firstSeen), payloadType: payloadType, routeType: routeType, version: payloadVersion}
	if size, ok := frame.HashSize(types.RouteType(routeType)); ok {
		key.hashSize = size
	}
	if scope != nil {
		key.scope, key.scoped = *scope, true
	}
	bucket, known := r.index[key]
	if !known {
		bucket = int32(len(r.buckets))
		r.index[key] = bucket
		r.buckets = append(r.buckets, key)
		r.packets = append(r.packets, packetCounts{})
	}
	r.packets[bucket].transmissions++
	r.packets[bucket].bytes += int64(len(frame))
	if channel != nil {
		r.channels[channelKey{hour: key.hour, hash: *channel, encrypted: encrypted}]++
	}
	return bucket
}

// AddObservation counts one stored observation in its transmission's bucket.
// An observation with no observer is in the packet totals but in no observer's
// row.
func (r *Rollups) AddObservation(bucket int32, observer *int64, snr, rssi *float64) {
	r.packets[bucket].observations++
	if observer == nil {
		return
	}
	key := observerHour{hour: r.buckets[bucket].hour, observer: *observer}
	totals := r.observers[key]
	if totals == nil {
		totals = &observerTotals{}
		r.observers[key] = totals
	}
	totals.observations++
	if snr != nil {
		totals.snr.add(*snr)
	}
	if rssi != nil {
		totals.rssi.add(*rssi)
	}
}

// RollupTotals are the sums over a range of hours.
type RollupTotals struct {
	Transmissions        int64
	Observations         int64
	ObserverObservations int64
	ChannelMessages      int64
}

// TotalsBefore sums the hours before end.
func (r *Rollups) TotalsBefore(end time.Time) RollupTotals {
	return r.totals(func(h time.Time) bool { return h.Before(end) })
}

// TotalsFrom sums the hours from start on.
func (r *Rollups) TotalsFrom(start time.Time) RollupTotals {
	return r.totals(func(h time.Time) bool { return !h.Before(start) })
}

func (r *Rollups) totals(inRange func(time.Time) bool) RollupTotals {
	var sum RollupTotals
	for i, key := range r.buckets {
		if inRange(key.hour) {
			sum.Transmissions += r.packets[i].transmissions
			sum.Observations += r.packets[i].observations
		}
	}
	for key, totals := range r.observers {
		if inRange(key.hour) {
			sum.ObserverObservations += totals.observations
		}
	}
	for key, messages := range r.channels {
		if inRange(key.hour) {
			sum.ChannelMessages += messages
		}
	}
	return sum
}

// OldestHour is the earliest hour any transmission was first seen in.
func (r *Rollups) OldestHour() (oldest time.Time, found bool) {
	for _, key := range r.buckets {
		if !found || key.hour.Before(oldest) {
			oldest, found = key.hour, true
		}
	}
	return oldest, found
}

// Seed writes the rollups for every hour before the cutoff and records the
// watermark in rollup_state. Hours from the cutoff on are not written: their
// raw rows load, and the rollup job recomputes them. Without a cutoff every raw
// row loads and the job recomputes every hour, so only the watermark is written,
// at midnight of the oldest loaded day (the day-grain rollups recompute whole days).
func (r *Rollups) Seed(ctx context.Context, tx pgx.Tx, cutoff Cutoff, now time.Time, report *Report) error {
	rolledThrough, found := r.OldestHour()
	if found {
		rolledThrough = time.Date(rolledThrough.Year(), rolledThrough.Month(), rolledThrough.Day(), 0, 0, 0, 0, time.UTC)
	}
	if cutoff.IsSet() {
		rolledThrough, found = cutoff.Boundary(), true
		if err := r.write(ctx, tx, cutoff.Boundary(), report); err != nil {
			return err
		}
	}
	if !found {
		return nil
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO rollup_state (name, rolled_through, updated_at) VALUES ('hourly', $1, $2)`, rolledThrough, now); err != nil {
		return fmt.Errorf("write rollup_state: %w", err)
	}
	report.Add("rollups: rollup_state rows written", 1)
	return nil
}

func (r *Rollups) write(ctx context.Context, tx pgx.Tx, end time.Time, report *Report) error {
	var packetRows [][]any
	order := make([]int, 0, len(r.buckets))
	for i, key := range r.buckets {
		if key.hour.Before(end) {
			order = append(order, i)
		}
	}
	sort.Slice(order, func(a, b int) bool {
		x, y := r.buckets[order[a]], r.buckets[order[b]]
		switch {
		case !x.hour.Equal(y.hour):
			return x.hour.Before(y.hour)
		case x.payloadType != y.payloadType:
			return x.payloadType < y.payloadType
		case x.routeType != y.routeType:
			return x.routeType < y.routeType
		case x.scoped != y.scoped:
			return !x.scoped
		case x.scope != y.scope:
			return x.scope < y.scope
		case x.hashSize != y.hashSize:
			return x.hashSize < y.hashSize
		}
		return x.version < y.version
	})
	for _, i := range order {
		key, counts := r.buckets[i], r.packets[i]
		packetRows = append(packetRows, []any{key.hour, key.payloadType, key.routeType, key.scopeName(), key.hashSizeValue(), key.version, counts.transmissions, counts.observations, counts.bytes})
	}
	if err := copyRows(ctx, tx, "packet_stats_hourly",
		[]string{"hour", "payload_type", "route_type", "scope_name", "hash_size", "payload_version", "transmissions", "observations", "bytes"}, packetRows); err != nil {
		return err
	}
	report.Add("rollups: packet_stats_hourly rows written", int64(len(packetRows)))

	var observerRows [][]any
	for key, totals := range r.observers {
		if !key.hour.Before(end) {
			continue
		}
		snrSum, snrMin, snrMax := totals.snr.stats()
		rssiSum, rssiMin, rssiMax := totals.rssi.stats()
		observerRows = append(observerRows, []any{key.hour, key.observer, totals.observations,
			totals.snr.count, snrSum, snrMin, snrMax, totals.rssi.count, rssiSum, rssiMin, rssiMax})
	}
	if err := copyRows(ctx, tx, "observer_stats_hourly",
		[]string{"hour", "observer_idx", "observations", "snr_count", "snr_sum", "snr_min", "snr_max",
			"rssi_count", "rssi_sum", "rssi_min", "rssi_max"}, observerRows); err != nil {
		return err
	}
	report.Add("rollups: observer_stats_hourly rows written", int64(len(observerRows)))

	var channelRows [][]any
	for key, messages := range r.channels {
		if key.hour.Before(end) {
			channelRows = append(channelRows, []any{key.hour, key.hash, key.encrypted, messages})
		}
	}
	if err := copyRows(ctx, tx, "channel_stats_hourly",
		[]string{"hour", "channel_hash", "channel_encrypted", "messages"}, channelRows); err != nil {
		return err
	}
	report.Add("rollups: channel_stats_hourly rows written", int64(len(channelRows)))
	return nil
}

// checkSeeded compares what the load accumulated with what the target holds.
// The accumulated totals must equal the rows the load stored plus the rows the
// cutoff excluded, the seeded hours must be in the tables as accumulated, and
// the hours from the cutoff on must be exactly the raw rows that loaded, so the
// job's recompute of those hours lands on the same numbers.
func (r *Rollups) checkSeeded(ctx context.Context, tx pgx.Tx, cutoff Cutoff, report *Report) error {
	all := r.TotalsFrom(time.Time{})
	transmissions := report.Count("transmissions: loaded") + report.Count("transmissions: excluded by the cutoff")
	observations := report.Count("observations: loaded") + report.Count("observations: excluded by the cutoff")
	if all.Transmissions != transmissions || all.Observations != observations {
		return fmt.Errorf("validate: rollups count %d transmissions and %d observations, the load saw %d and %d",
			all.Transmissions, all.Observations, transmissions, observations)
	}
	report.Add("rollups: transmissions counted over all hours", all.Transmissions)
	report.Add("rollups: observations counted over all hours", all.Observations)

	if !cutoff.IsSet() {
		return nil
	}
	seeded := r.TotalsBefore(cutoff.Boundary())
	var stored RollupTotals
	if err := tx.QueryRow(ctx, `SELECT
		COALESCE((SELECT sum(transmissions) FROM packet_stats_hourly), 0)::bigint,
		COALESCE((SELECT sum(observations) FROM packet_stats_hourly), 0)::bigint,
		COALESCE((SELECT sum(observations) FROM observer_stats_hourly), 0)::bigint,
		COALESCE((SELECT sum(messages) FROM channel_stats_hourly), 0)::bigint`).
		Scan(&stored.Transmissions, &stored.Observations, &stored.ObserverObservations, &stored.ChannelMessages); err != nil {
		return fmt.Errorf("validate: read seeded rollups: %w", err)
	}
	if stored != seeded {
		return fmt.Errorf("validate: seeded rollups hold %+v, the load accumulated %+v for the hours before %s", stored, seeded, cutoff.Boundary().Format(time.RFC3339))
	}

	live := r.TotalsFrom(cutoff.Boundary())
	var rawTransmissions, rawObservations int64
	if err := tx.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM transmissions WHERE first_seen >= $1),
		(SELECT count(*) FROM observations o JOIN transmissions t ON t.id = o.transmission_id WHERE t.first_seen >= $1)`,
		cutoff.Boundary()).Scan(&rawTransmissions, &rawObservations); err != nil {
		return fmt.Errorf("validate: count raw rows from the cutoff: %w", err)
	}
	if rawTransmissions != live.Transmissions || rawObservations != live.Observations {
		return fmt.Errorf("validate: the raw rows from %s hold %d transmissions and %d observations, the load accumulated %d and %d",
			cutoff.Boundary().Format(time.RFC3339), rawTransmissions, rawObservations, live.Transmissions, live.Observations)
	}
	return nil
}

package main

import (
	"context"
	"log"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

// UpsertObserver inserts or updates an observer using the current wall-clock
// time as last_seen. A nil name means the observer sent none and keeps the
// stored name; a pointer to "" is a blank name and overwrites it. Use UpsertObserverAt when the message envelope provides
// an observer receive-time (e.g. MQTT status and data packet handlers).
func (s *Store) UpsertObserver(ctx context.Context, id string, name *string, iata string, meta *observers.Meta) error {
	return s.UpsertObserverAt(ctx, id, name, iata, meta, time.Now().UTC())
}

// UpsertObserverAt inserts or updates an observer with an explicit lastSeen
// timestamp (typically the observer receive-time from the MQTT envelope). The
// SQL uses GREATEST so last_seen never moves backwards — a retained or
// replayed message whose rxTime pre-dates the existing last_seen is a no-op
// for that field, preventing offline observers from flashing as Online on
// reconnect.
func (s *Store) UpsertObserverAt(ctx context.Context, id string, name *string, iata string, meta *observers.Meta, lastSeen time.Time) error {
	return s.upsertObserver(ctx, id, name, iata, meta, lastSeen, false)
}

// UpsertObserverStatusAt is UpsertObserverAt for a live status message: the
// same write, but it adds 0 to packet_count, because a status message is a sign
// of life and not a packet. An observer first seen through one starts at 0.
func (s *Store) UpsertObserverStatusAt(ctx context.Context, id string, name *string, iata string, meta *observers.Meta, lastSeen time.Time) error {
	return s.upsertObserver(ctx, id, name, iata, meta, lastSeen, true)
}

func (s *Store) upsertObserver(ctx context.Context, id string, name *string, iata string, meta *observers.Meta, lastSeen time.Time, fromStatus bool) error {
	ingestNow := time.Now().UTC()
	if lastSeen.IsZero() {
		lastSeen = ingestNow
	}

	_, err := s.db.CreateOrUpdateObserver(ctx, observers.Input{
		ID:         id,
		Name:       name,
		IATA:       iata,
		Meta:       meta,
		LastSeen:   lastSeen,
		IngestNow:  ingestNow,
		FromStatus: fromStatus,
	})
	if err != nil {
		s.Stats.WriteErrors.Add(1)
		return err
	}
	s.Stats.ObserverUpserts.Add(1)

	return s.db.ReactivateObserver(ctx, id)
}

// UpsertObserverRetained applies the metadata from a RETAINED status message
// without treating it as a sign of life. The broker replays retained messages
// on every subscribe, so an ingestor restart would otherwise stamp last_seen
// with the restart time for every observer that ever published one — making
// dead observers permanently un-ageable by RemoveStaleObservers, and undoing
// any inactive flag it did manage to set.
//
// Deliberately narrower than UpsertObserverAt: it updates metadata columns on
// an existing row only. It does not advance last_seen, does not clear
// inactive, does not bump packet_count, and does not INSERT — a retained-only
// observer the analyzer has never heard from live describes a past that may be
// months old and does not belong in the list. A live message from the same
// observer arrives moments later and creates the row through the normal path.
func (s *Store) UpsertObserverRetained(ctx context.Context, id string, name *string, iata string, meta *observers.Meta) error {
	err := s.db.UpdateObserverMetadataIfRetained(ctx, observers.MetadataInput{
		ID:   id,
		Name: name,
		IATA: iata,
		Meta: meta,
	})
	if err != nil {
		s.Stats.WriteErrors.Add(1)
		return err
	}
	return nil
}

// RecordNaiveSkew is called when resolveRxTimeCore() clamps a packet's envelope
// timestamp because the observer is emitting a zone-less local-time string
// off from UTC by more than 15 min (issue #1478). Stamps the observer's
// clock_skew_seconds / clock_skew_count_24h / clock_last_naive_at so the
// server can surface a ⚠️ chip + banner in the UI.
//
// The count is reset to 1 (not incremented) if no event has been recorded in
// the past 24h, otherwise incremented. deltaSec is signed: negative = observer
// clock is behind UTC, positive = ahead.
// TODO: Move out of the store
func (s *Store) RecordNaiveSkew(ctx context.Context, observerID string, deltaSec int64, now time.Time) error {
	if observerID == "" {
		return nil
	}
	return s.db.RecordNaiveSkew(ctx, observerID, int32(deltaSec), now)
}

// SoftDeleteBlacklistedObservers marks observers in the blacklist as
// inactive=1 so they are hidden from API responses. Owned by ingestor
// per #1287. Runs once at startup.
func (s *Store) SoftDeleteBlacklistedObservers(ctx context.Context, blacklist []string) {
	n, err := s.db.SoftDeleteBlacklistedObservers(ctx, blacklist)
	if err != nil {
		log.Printf("[observer-blacklist] warning: soft-delete failed: %v", err)
		return
	}
	if n > 0 {
		log.Printf("[observer-blacklist] soft-deleted %d blacklisted observer(s)", n)
	}
}

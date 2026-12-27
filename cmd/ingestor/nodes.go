package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/nodes"

	"github.com/OKI-Mesh/CoreScope/internal/decoder"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

// IncrementAdvertCount increments advert_count for a node by public key.
func (s *Store) IncrementAdvertCount(ctx context.Context, pubKey string) error {
	err := s.db.IncrementNodeAdvertCount(ctx, pubKey)
	return err
}

// MarkNodeForeign sets foreign_advert=1 on the node row identified by pubKey.
// Used when an ADVERT arrives whose GPS lies outside the configured geofilter
// polygon (#730). Idempotent — safe to call repeatedly. No-op if pubKey is
// empty.
func (s *Store) MarkNodeForeign(ctx context.Context, pubKey string) error {
	if pubKey == "" {
		return nil
	}
	err := s.db.SetForeignAdvert(ctx, pubKey)
	if err != nil {
		s.Stats.WriteErrors.Add(1)
	}
	return err
}

// touchRelayNodes refreshes nodes.last_seen for nodes observed as
// relay hops, so a node that forwards traffic stays fresh even when it
// adverts rarely or not at all.
//
// Callers must not run it concurrently: relayTouched has no lock of its own.
// Its only caller is InsertTransmission, which runs on the ingest buffer's
// single worker goroutine.
//
// Ownership (#1283/#1287/#1289): nodes is written by the ingestor only; the
// server connection is read-only.
//
// Callers pass the resolved pubkeys already computed for
// observations.hop_nodes (#1547/#1560). Only unambiguously resolved hops
// reach this function, so a 1-byte prefix collision cannot keep a silent node
// alive. resolvedPubkeys already dedups, so no second pass here.
//
// Never inserts: the UPDATE matches an existing row or does nothing.
// Never rewinds: the last_seen guard makes out-of-order ingest a no-op.
// CreateOrUpdateNode is monotonic in the same direction, so an ADVERT cannot
// undo a touch.
func (s *Store) touchRelayNodes(ctx context.Context, pubkeys []string, rxTime time.Time) {
	if len(pubkeys) == 0 {
		return
	}

	if s.relayTouched == nil {
		s.relayTouched = make(map[string]time.Time)
	}
	if len(s.relayTouched) >= relayTouchedMaxEntries {
		s.compactRelayTouched(rxTime)
	}
	for _, pk := range pubkeys {
		if pk == "" {
			continue
		}
		if last, ok := s.relayTouched[pk]; ok && rxTime.Sub(last) < relayTouchDebounce {
			continue
		}
		n, err := s.db.TouchNodeLastSeen(ctx, pk, rxTime)
		if err != nil {
			log.Printf("[db] touch node last_seen (non-fatal): %v", err)
		}

		s.relayTouched[pk] = rxTime
		if n > 0 {
			s.Stats.RelayTouches.Add(n)
		}
	}
}

// UpdateNodeDefaultScope records the most-recently observed region scope for a
// node. Skips the UPDATE when the stored value already matches to avoid
// redundant writes on the hot MQTT ingest path. //
// Defense-in-depth (#1534): an empty scope is treated as a no-op. The call
// site at handleMessage is the primary guard (shouldUpdateDefaultScope),
// but this layer refuses the invalid write so a future caller cannot
// reintroduce the bug by passing "" directly.
func (s *Store) UpdateNodeDefaultScope(ctx context.Context, pubkey, scope string) error {
	if scope == "" {
		return nil // #1534: refuse the invalid write; shouldUpdateDefaultScope is the primary guard
	}
	return s.db.UpdateNodeDefaultScope(ctx, pubkey, scope)
}

// UpdateNodeConfiguredScope records the region scopes a node has CONFIGURED,
// as concrete evidence from an observer /neighbors report (#1865). Unlike
// UpdateNodeDefaultScope (inferred, overwritten on every observation), this is
// only called for the observer's own `self` scopes and for neighbors whose OTA
// scope query returned status="responded" — so the caller, not this method,
// gates on status. An empty scope IS a valid "responded, no scopes configured"
// statement and is stored; a timeout must simply not reach this method.
//
// reportedAt is the report envelope timestamp (ISO-8601). An out-of-order older
// report from the same observer must not clobber a newer confirmed value.
func (s *Store) UpdateNodeConfiguredScope(ctx context.Context, pubkey, observer, scope string, reportedAt time.Time) error {
	if pubkey == "" || observer == "" {
		return nil
	}
	list := scopes.ConfiguredList(normalizeScopeList(scope))
	if list.IsTooLong() {
		return fmt.Errorf("scope list for %.8s is %d bytes, over the %d byte cap", pubkey, len(list.String()), scopes.MaxConfiguredLen)
	}
	return s.db.UpsertNeighborsReportRegions(ctx, pubkey, observer, list, reportedAt, time.Now().UTC())
}

func advertNode(payload *decoder.Payload, at time.Time) *nodes.Input {
	role, ok := decoder.AdvertRole(payload.Flags)
	if !ok {
		return nil
	}
	return &nodes.Input{
		PublicKey:    payload.PubKey,
		Name:         payload.Name,
		Role:         role,
		Lat:          payload.Lat,
		Lon:          payload.Lon,
		BatteryMv:    payload.BatteryMv,
		TemperatureC: payload.TemperatureC,
		RxTime:       at,
	}
}

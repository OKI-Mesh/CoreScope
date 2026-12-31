package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"

	"github.com/OKI-Mesh/CoreScope/internal/lora"
	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// InsertTransmission inserts a decoded packet into transmissions + observations.
// Returns true if a new transmission was created (not a duplicate hash).
func (s *Store) InsertTransmission(ctx context.Context, data *PacketData) (bool, error) {
	hash := data.Hash
	if hash == "" {
		return false, nil
	}

	ingestNow := time.Now().UTC()

	// PacketData.Timestamp is server time, set in BuildPacketData (#1370), so there
	// is nothing to parse. The zero value only appears when a caller didn't set one.
	rxTime := data.Timestamp.UTC()
	if rxTime.IsZero() {
		rxTime = ingestNow
	}

	// Every copy is recorded, so the clean one is known when a shifted copy
	// arrives: a frame whose path-length byte over-claimed hops reads the first
	// bytes of its payload as hops (#2569), and those are no evidence of who
	// transmitted it.
	shifted := s.shifted.Observe(data.RawHex, rxTime)

	// Resolve observer_idx and update last_seen
	observerIdx := s.db.ResolveObserverAndTouch(ctx, data.ObserverID, ingestNow)

	// Resolve hop prefixes to full pubkeys for observations.resolved_path. A hop
	// that several nodes could be is named only when the stored neighbor links
	// back one of them (neighbors.AffinityOnly); a hop the evidence cannot settle
	// keeps a NULL resolved_pubkey rather than a guess.
	hops := parsePathArray(data.PathJSON)
	resolved := hopPubkeys(s.pathResolver().Path(hops, data.FromPubkey, neighbors.AffinityOnly, ingestNow))
	signal := lora.Signal{SNR: data.SNR, RSSI: data.RSSI}.Measured()
	obs := transmissions.ObservationInput{
		ObserverIdx: observerIdx,
		Direction:   data.Direction,
		SNR:         signal.SNR,
		RSSI:        signal.RSSI,
		Score:       data.Score,
		PathHash:    types.HopList(hops).Hash(),
		Timestamp:   rxTime,
		RawHex:      data.RawHex,
	}
	input := transmissions.Input{
		RawHex:           data.RawHex,
		Hash:             hash,
		RouteType:        data.RouteType,
		PayloadType:      data.PayloadType,
		PayloadVersion:   data.PayloadVersion,
		DecodedJSON:      data.DecodedJSON,
		ChannelHash:      data.ChannelHash,
		ChannelEncrypted: data.ChannelEncrypted,
		ScopeMatch:       data.ScopeMatch,
		ScopeName:        scopeNameForDB(data),
		Code1:            data.Code1,
		Code2:            data.Code2,
		Advert:           data.Advert,
	}

	// The transmission, its advertising node and the observation are one
	// transaction: a failure keeps none of them, so the caller's count of new
	// adverts and the next copy of the packet both start from nothing stored.
	var isNew, inserted bool
	err := retryOnConnection(ctx, "record packet", func() error {
		var err error
		_, isNew, inserted, err = s.db.RecordPacket(ctx, input, obs, hops, resolved, rxTime)
		return err
	})
	if err != nil {
		s.Stats.WriteErrors.Add(1)
		return false, fmt.Errorf("record packet: %w", err)
	}
	if isNew {
		s.Stats.TransmissionsInserted.Add(1)
	} else {
		s.Stats.DuplicateTransmissions.Add(1)
	}
	if data.Advert != nil {
		s.Stats.NodeUpserts.Add(1)
	}
	if inserted {
		s.Stats.ObservationsInserted.Add(1)
	}
	// Only a flood frame whose hops have transmitted it says those nodes are
	// alive: tracing or messaging a switched-off repeater must not keep it
	// looking recently heard. And only a hop that one node can be names a node
	// that transmitted: observations.resolved_path above may hold a node picked
	// by neighbor affinity among several that share the prefix, which is a good
	// way to draw the path and no proof of who was awake. resolved_path is still
	// written for every observation.
	if data.HopsTransmitted() && !shifted {
		s.touchRelayNodes(ctx, s.pathResolver().UniquePubkeys(hops), rxTime)
	}

	return isNew, nil
}

// parsePathArray returns the hop strings from a path_json blob.
// Defensive against missing/invalid JSON.
func parsePathArray(s string) []string {
	if s == "" || s == "[]" {
		return nil
	}
	var arr []string
	if json.Unmarshal([]byte(s), &arr) != nil {
		return nil
	}
	return packetpath.LowerHops(arr)
}

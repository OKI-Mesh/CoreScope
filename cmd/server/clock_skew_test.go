package main

import (
	"fmt"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Regression test for #1094: the bimodal-clock warning currently exposes only
// RecentBadSampleCount, leaving the UI to render "⚠️ N of M adverts had
// nonsense timestamps" without telling the operator WHICH packets were bad.
//
// This test pins the additive API contract: alongside the count, the response
// must expose RecentBadSamples — a slice of (hash, advertTS, skewSec) — so the
// frontend can render each offending hash as a clickable link with its bad
// timestamp.
// Seeds 5 recent adverts: 3 healthy (~-20s skew) and 2 with a "nonsense"
// bimodal-bad timestamp (|skew| in (1h, 24h]). The recent window is exactly
// 5 samples, so all five are inside it.
func seedIssue1094Repro(t *testing.T) (*PacketStore, []string, []int64) {
	t.Helper()
	ps := NewPacketStore(nil, nil)
	pt := types.PayloadADVERT

	const pubkey = "BADTS1094"
	baseObs := time.Date(2026, 5, 17, 6, 40, 0, 0, time.UTC) // equivalent to the old 1779000000

	var txs []*StoreTx
	var badHashes []string
	var badAdvertTSs []int64

	// 3 healthy adverts (skew = -20s).
	for i := 0; i < 3; i++ {
		obsTime := baseObs.Add(time.Duration(i) * time.Minute)
		advTS := obsTime.Add(-20 * time.Second).Unix()
		txs = append(txs, &StoreTx{
			Transmission: transmissions.Transmission{Hash: "healthy-1094-" + formatInt64(int64(i)), PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"BADTS1094"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTime},
			},
		})
	}

	// 2 nonsense-timestamp adverts (skew = -7200s = -2h — bimodal-bad,
	// below the 24h RTC-reset exclusion so they DO count in recentBadCount).
	for i := 0; i < 2; i++ {
		obsTS := baseObs.Add(time.Duration(3+i) * 60)
		advTS := obsTS.Add(-2 * time.Hour).Unix()
		hash := "bad-1094-" + formatInt64(int64(i))
		txs = append(txs, &StoreTx{
			Transmission: transmissions.Transmission{Hash: hash, PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"BADTS1094"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTS},
			},
		})
		badHashes = append(badHashes, hash)
		badAdvertTSs = append(badAdvertTSs, advTS)
	}

	ps.mu.Lock()
	ps.byNode[pubkey] = txs
	for _, tx := range txs {
		ps.byPayloadType[4] = append(ps.byPayloadType[4], tx)
	}
	ps.clockSkew.computeInterval = 0
	ps.mu.Unlock()
	return ps, badHashes, badAdvertTSs
}

func TestIssue1094_RecentBadSamples_ExposesHashAndTimestamp(t *testing.T) {
	ps, wantHashes, wantAdvertTSs := seedIssue1094Repro(t)
	r := ps.GetNodeClockSkew("BADTS1094")
	if r == nil {
		t.Fatal("expected clock skew result")
	}

	// Pre-condition: count must already be 2 (gates the test against the
	// existing field — if this drops we'd be measuring the wrong thing).
	if r.RecentBadSampleCount != 2 {
		t.Fatalf("RecentBadSampleCount = %d, want 2 (seed bug, not the field-under-test)",
			r.RecentBadSampleCount)
	}

	if len(r.RecentBadSamples) != 2 {
		t.Fatalf("RecentBadSamples len = %d, want 2 — operators need to see which "+
			"adverts had nonsense timestamps, not just the count",
			len(r.RecentBadSamples))
	}

	gotByHash := map[string]int64{}
	for _, bs := range r.RecentBadSamples {
		gotByHash[bs.Hash] = bs.AdvertTime.Unix()
	}
	for i, h := range wantHashes {
		ts, ok := gotByHash[h]
		if !ok {
			t.Errorf("RecentBadSamples missing hash %q", h)
			continue
		}
		if ts != wantAdvertTSs[i] {
			t.Errorf("RecentBadSamples[%q].AdvertTime = %d, want %d (the bad advert time)",
				h, ts, wantAdvertTSs[i])
		}
	}
}

// Regression tests for #1285:
//
// Bug A: per-hash evidence's MedianCorrectedSkewSec includes 700-day RTC-reset
//        outliers, dragging the displayed median into "−704d 18h" garbage even
//        though every recent sample is small (< 30s).
//
// Bug B: RecentBadSampleCount counts samples outside the *displayed* recent
//        window (or counts against raw skew, not corrected) → "3 of last 5
//        adverts had nonsense timestamps" warning fires on healthy nodes.
//
// Both must pass without disturbing the existing bimodal / no-clock logic.

// Synthesizes the repro from issue #1285:
//
//	30 healthy adverts (skew ~−20s) + 1 historical advert with an RTC reset
//	(advertTS = 2024-06-13, observed today → −705d skew).
//
// Returns the populated store.
func seedIssue1285Repro(t *testing.T) *PacketStore {
	t.Helper()
	ps := NewPacketStore(nil, nil)
	pt := types.PayloadADVERT

	const pubkey = "RTCRESET"
	const skew = -20 * time.Second // node clock is 20s BEHIND wall-clock

	baseObs := time.Unix(1779000000, 0).UTC() // ~mid-2026
	rtcResetAdv := int64(1718281640)          // 2024-06-13 (from the issue repro); payload value, stays unix seconds

	var txs []*StoreTx

	// 30 healthy adverts spanning the older end of the recent window.
	for i := 0; i < 30; i++ {
		obsTime := baseObs.Add(time.Duration(i) * time.Minute)
		advTS := obsTime.Add(skew).Unix()
		tx := &StoreTx{
			Transmission: transmissions.Transmission{Hash: "healthy-" + formatInt64(int64(i)), PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"RTCRESET"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTime},
			},
		}
		txs = append(txs, tx)
	}

	// One RTC-reset packet observed MOST RECENTLY (so it sits in the
	// per-hash evidence list AND is included in the recent-window count
	// on master). Its advertTS is from 2024 → corrected skew ≈ -60M sec.
	rtcResetObs := baseObs.Add(31 * time.Minute) // 30*60 + 60 seconds after base
	rtcTx := &StoreTx{
		Transmission: transmissions.Transmission{Hash: "rtc-reset-0001", PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(rtcResetAdv) + `},"pubKey":"RTCRESET"}`},
		Observations: []*StoreObs{
			{ObserverID: "obs1", Timestamp: rtcResetObs},
		},
	}
	txs = append(txs, rtcTx)

	ps.mu.Lock()
	ps.byNode[pubkey] = txs
	for _, tx := range txs {
		ps.byPayloadType[4] = append(ps.byPayloadType[4], tx)
	}
	ps.clockSkew.computeInterval = 0
	ps.mu.Unlock()
	return ps
}

// Bug A — per-hash evidence median must EXCLUDE the 705-day RTC-reset outlier.
// On master this asserts on the RTC-reset hash's MedianCorrectedSkewSec being
// ≈ −60M sec ("−704d 18h"); after the fix the field is suppressed (0) or
// otherwise marked insufficient, never displayed as the garbage value.
func TestIssue1285_HashEvidence_OutlierExcludedFromMedian(t *testing.T) {
	ps := seedIssue1285Repro(t)
	r := ps.GetNodeClockSkew("RTCRESET")
	if r == nil {
		t.Fatal("expected clock skew result")
	}

	// The recent-hash evidence list is the source of the "median corrected:
	// −704d 18h" string in the UI. After the fix, NO entry in this list
	// should report a |median| above the 24h sanity threshold — the fix is
	// to drop outlier samples (or flag the hash as insufficient-data) before
	// publishing the median.
	const maxSaneAbsSec = float64(24 * 3600)
	for _, ev := range r.RecentHashEvidence {
		if abs(ev.MedianCorrectedSkewSec) > maxSaneAbsSec {
			t.Errorf("hash %s exposes outlier-dominated median %.0fs (~%.1fd); "+
				"expected entry to be filtered out or marked insufficient (|median| <= %.0fs)",
				ev.Hash, ev.MedianCorrectedSkewSec,
				ev.MedianCorrectedSkewSec/86400, maxSaneAbsSec)
		}
	}
}

// Bug B — RecentBadSampleCount must be 0 when every sample in the recent
// window is healthy (<30s |corrected skew|). On master this fires because
// "recent" is computed over the wrong set (or against raw skew).
func TestIssue1285_RecentBadCount_NotPollutedByOldOutlier(t *testing.T) {
	ps := seedIssue1285Repro(t)
	r := ps.GetNodeClockSkew("RTCRESET")
	if r == nil {
		t.Fatal("expected clock skew result")
	}
	if r.RecentBadSampleCount != 0 {
		t.Errorf("RecentBadSampleCount = %d, want 0 — recent samples are all "+
			"~−20s (healthy); the historical RTC-reset outlier is outside the "+
			"recent window and must not be counted", r.RecentBadSampleCount)
	}
	if r.Severity == types.SkewBimodalClock || r.Severity == types.SkewNoClock {
		t.Errorf("severity = %v, want ok/warning — recent samples are all "+
			"healthy (~−20s skew), one historical outlier must not flip the node "+
			"to bimodal/no-clock", r.Severity)
	}
}

func abs(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// Regression tests for #1816 / #1818:
//
// getNodeClockSkewLocked() iterated every ADVERT transaction indexed under
// a pubkey in s.byNode WITHOUT checking whether the node actually
// originated (self-signed) that advert. byNode is an involvement index
// (store.go:1696-1705, indexResolvedPathHops, #1558/#1352): a transmission
// is also indexed under every relay-hop pubkey extracted from an
// observation's resolved_path. So a relay that merely forwarded a
// broken-clock node's advert inherited that node's skew as if it were its
// own — producing:
//
//   - Fleet-wide false no_clock / bimodal_clock classifications on healthy
//     relays whose only "bad" samples are adverts they relayed (#1816).
//   - Bit-identical RecentMedianSkewSec "clusters" across unrelated relays
//     that all forwarded the same broken-clock originator (#1816).
//   - A single relay showing a nonsense multi-day skew even though its own
//     self-adverts are perfectly healthy, because 1-2 relayed adverts from
//     a broken originator landed in the tail of its small recent-window
//     sample (#1818 — the "island" repro from cwichura).
//
// The fix (txOriginatedBy in clock_skew.go) restricts the ADVERT filter in
// getNodeClockSkewLocked to self-originated adverts only (decoded pubKey
// == pubkey), leaving byNode itself untouched (#1558/#1352 still depend on
// the broader involvement index for other consumers).
// ── txOriginatedBy ───────────────────────────────────────────────────────────

func TestTxOriginatedBy(t *testing.T) {
	pt := types.PayloadADVERT
	selfTx := &StoreTx{
		Transmission: transmissions.Transmission{Hash: "self-1", PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":1700000000},"pubKey":"AABBCC"}`},
	}
	foreignTx := &StoreTx{
		Transmission: transmissions.Transmission{Hash: "foreign-1", PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":1700000000},"pubKey":"DDEEFF"}`},
	}
	noPubkeyTx := &StoreTx{
		Transmission: transmissions.Transmission{Hash: "nopk-1", PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":1700000000}}`},
	}
	mixedCaseTx := &StoreTx{
		Transmission: transmissions.Transmission{Hash: "case-1", PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":1700000000},"pubKey":"aabbcc"}`},
	}

	if !txOriginatedBy(selfTx, "AABBCC") {
		t.Error("expected self-signed advert to match its own pubkey")
	}
	if txOriginatedBy(foreignTx, "AABBCC") {
		t.Error("expected advert from a different originator NOT to match")
	}
	if txOriginatedBy(noPubkeyTx, "AABBCC") {
		t.Error("expected advert with no decoded pubKey NOT to match anything")
	}
	if !txOriginatedBy(mixedCaseTx, "AABBCC") {
		t.Error("expected case-insensitive pubkey match to succeed")
	}
}

// ── #1816: relay must not inherit the originator's skew ───────────────────────

// A relay ("RELAY001") only ever transmits healthy self-adverts (skew ~0s).
// It also forwards adverts from a broken-clock originator ("BROKENORIG",
// skew ~+100,500s, matching the #1816 report's +100.5k band) — those
// transmissions are indexed under RELAY001 in byNode too, exactly as
// indexResolvedPathHops does for real relay-hop traffic. Before the fix,
// these foreign adverts polluted RELAY001's skew stream and could flip its
// severity to no_clock/bimodal even though every advert RELAY001 itself
// sent is fine.
func TestIssue1816_RelayDoesNotInheritOriginatorSkew(t *testing.T) {
	ps := NewPacketStore(nil, nil)
	pt := types.PayloadADVERT
	baseObs := time.Unix(1700000000, 0).UTC()

	var relayTxs []*StoreTx

	// RELAY001's own healthy adverts: skew ~0s.
	for i := 0; i < 5; i++ {
		obsTime := baseObs.Add(time.Duration(i) * 5 * time.Minute)
		advTS := obsTime.Add(-2 * time.Second).Unix() // 2s behind, trivially healthy
		tx := &StoreTx{
			Transmission: transmissions.Transmission{Hash: "relay-self-" + formatInt64(int64(i)), PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"RELAY001"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTime},
			},
		}
		relayTxs = append(relayTxs, tx)
	}

	// BROKENORIG's adverts: skew ~+100,500s (matches the #1816 band).
	// These are indexed under RELAY001 too (simulating indexResolvedPathHops
	// adding the transmission under the relay-hop pubkey), but their
	// decoded pubKey is BROKENORIG, not RELAY001.
	for i := 0; i < 5; i++ {
		obsTime := baseObs.Add(time.Duration(100+i) * 5 * time.Minute)
		advTS := obsTime.Add(100500 * time.Second).Unix()
		tx := &StoreTx{
			Transmission: transmissions.Transmission{Hash: "relayed-foreign-" + formatInt64(int64(i)), PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"BROKENORIG"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTime},
			},
		}
		relayTxs = append(relayTxs, tx)
	}

	ps.mu.Lock()
	ps.byNode["RELAY001"] = relayTxs
	for _, tx := range relayTxs {
		ps.byPayloadType[4] = append(ps.byPayloadType[4], tx)
	}
	ps.clockSkew.computeInterval = 0
	ps.mu.Unlock()

	r := ps.GetNodeClockSkew("RELAY001")
	if r == nil {
		t.Fatal("expected clock skew result for RELAY001")
	}
	if r.Severity != types.SkewOK {
		t.Errorf("severity = %v, want ok — relay's own adverts are healthy; "+
			"relayed foreign adverts must not be attributed to it", r.Severity)
	}
	if abs(r.RecentMedianSkewSec) > 5 {
		t.Errorf("recentMedianSkewSec = %v, want ~0 (only RELAY001's own adverts "+
			"should count, not the relayed +100.5k s originator adverts)", r.RecentMedianSkewSec)
	}
	// Sample count must reflect only the 5 self-originated adverts.
	if r.RecentSampleCount != 5 {
		t.Errorf("recentSampleCount = %d, want 5 (relayed adverts must be excluded)", r.RecentSampleCount)
	}
}

// ── #1816: bit-identical clusters across relays disappear ─────────────────────

// Five distinct relay pubkeys never self-advert at all — they only forward
// a single broken-clock originator's advert. Before the fix, each relay's
// GetNodeClockSkew would report the SAME bit-identical skew as the
// originator (a false "cluster"). After the fix, a node with zero
// self-originated adverts must report no clock-skew data at all (nil),
// since it never actually said anything about its own clock.
func TestIssue1816_PureRelaysReportNoSkew_NoBitIdenticalCluster(t *testing.T) {
	ps := NewPacketStore(nil, nil)
	pt := types.PayloadADVERT
	baseObs := time.Unix(1700000000, 0).UTC()

	const originator = "BROKENORIG2"
	obsTime := baseObs
	advTS := obsTime.Add(201000 * time.Second).Unix() // matches the #1816 report's +201k s band

	originatorTx := &StoreTx{
		Transmission: transmissions.Transmission{Hash: "originator-advert-1", PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"` + originator + `"}`},
		Observations: []*StoreObs{
			{ObserverID: "obs1", Timestamp: obsTime},
		},
	}

	relayKeys := []string{"RLY-A", "RLY-B", "RLY-C", "RLY-D", "RLY-E"}

	ps.mu.Lock()
	// The originator's own byNode entry (legitimate — it self-signed this advert).
	ps.byNode[originator] = []*StoreTx{originatorTx}
	// Each relay is ALSO indexed under this same transmission (as
	// indexResolvedPathHops does for every relay hop in the resolved path),
	// but none of them ever self-advert.
	for _, rk := range relayKeys {
		ps.byNode[rk] = []*StoreTx{originatorTx}
	}
	ps.byPayloadType[4] = []*StoreTx{originatorTx}
	ps.clockSkew.computeInterval = 0
	ps.mu.Unlock()

	// The originator itself should still report its own (bad) skew.
	origResult := ps.GetNodeClockSkew(originator)
	if origResult == nil {
		t.Fatal("expected clock skew result for the originator")
	}
	if abs(origResult.RecentMedianSkewSec-201000) > 5 {
		t.Errorf("originator recentMedianSkewSec = %v, want ~201000", origResult.RecentMedianSkewSec)
	}

	// None of the pure relays ever said anything about their own clock —
	// they must report nil, not a copy of the originator's skew.
	for _, rk := range relayKeys {
		r := ps.GetNodeClockSkew(rk)
		if r != nil {
			t.Errorf("relay %s: expected nil (no self-originated adverts), "+
				"got skew=%v — this is the bit-identical false cluster from #1816",
				rk, r.RecentMedianSkewSec)
		}
	}
}

// ── #1818: two foreign adverts must not poison an otherwise-healthy node ──────

// Reproduces the cwichura "island" report: a node's own adverts are all
// healthy (~0s skew), but two adverts from a broken-clock originator
// (skew ~10 days) are present in its byNode entry — exactly the volume
// described in the issue ("Only 2 adverts out of all the adverts seen are
// from other nodes"). Because getNodeClockSkewLocked sorts by time and
// takes only the last recentSkewWindowCount samples, even 2 catastrophic
// foreign samples can dominate the tail of a small window. After the fix,
// they must be excluded entirely since they aren't self-originated.
func TestIssue1818_TwoForeignAdvertsDoNotPoisonIslandNode(t *testing.T) {
	ps := NewPacketStore(nil, nil)
	pt := types.PayloadType(4) // ADVERT
	baseObs := time.Unix(1700000000, 0).UTC()

	const island = "ISLAND001"
	var txs []*StoreTx

	// Plenty of healthy self-adverts (island node mostly talks to itself).
	for i := 0; i < 8; i++ {
		obsTime := baseObs.Add(time.Duration(i) * 5 * time.Minute)
		advTS := obsTime.Add(-1 * time.Second).Unix() // ~0s skew
		tx := &StoreTx{
			Transmission: transmissions.Transmission{Hash: "island-self-" + formatInt64(int64(i)), PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"` + island + `"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTime},
			},
		}
		txs = append(txs, tx)
	}

	// Two foreign adverts from a broken-clock originator, landing at the
	// tail of the recent window (most recent timestamps), skew ~10 days —
	// matching the report's "off by nearly ten days".
	for i := 0; i < 2; i++ {
		obsTime := baseObs.Add(time.Duration(100+i) * 5 * time.Minute)
		advTS := obsTime.Add(10 * 24 * time.Hour).Unix()
		tx := &StoreTx{
			Transmission: transmissions.Transmission{Hash: "island-foreign-" + formatInt64(int64(i)), PayloadType: pt, DecodedJSON: `{"payload":{"timestamp":` + formatInt64(advTS) + `},"pubKey":"OFFCLOCKORIG"}`},
			Observations: []*StoreObs{
				{ObserverID: "obs1", Timestamp: obsTime},
			},
		}
		txs = append(txs, tx)
	}

	ps.mu.Lock()
	ps.byNode[island] = txs
	for _, tx := range txs {
		ps.byPayloadType[4] = append(ps.byPayloadType[4], tx)
	}
	ps.clockSkew.computeInterval = 0
	ps.mu.Unlock()

	r := ps.GetNodeClockSkew(island)
	if r == nil {
		t.Fatal("expected clock skew result for island node")
	}
	if r.Severity == types.SkewNoClock || r.Severity == types.SkewBimodalClock {
		t.Errorf("severity = %v, want ok/warning — the node's own adverts are "+
			"healthy; the two foreign adverts must not be attributed to it (#1818)",
			r.Severity)
	}
	if abs(r.RecentMedianSkewSec) > 5 {
		t.Errorf("recentMedianSkewSec = %v, want ~0 (foreign adverts excluded)", r.RecentMedianSkewSec)
	}
	// recentSkewWindowCount caps the window at 5 most-recent samples; with
	// the 2 foreign adverts excluded, those 5 must all come from the
	// island node's own healthy stream.
	if r.RecentSampleCount != recentSkewWindowCount {
		t.Errorf("recentSampleCount = %d, want %d (only self-originated adverts, "+
			"windowed)", r.RecentSampleCount, recentSkewWindowCount)
	}
}

// formatInt64 is a test helper to format int64 as string for JSON embedding.
func formatInt64(n int64) string {
	return fmt.Sprintf("%d", n)
}

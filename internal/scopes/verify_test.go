package scopes

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

// realTransportFloodPacket is transmission 0a065d41d51f1f77 from the live
// instance, captured 2026-09-07. Header 0x14 = route_type 0 (TRANSPORT_FLOOD),
// payload_type 5 (GRP_TXT); transport codes 9209/0000; path byte 0x41 =
// hash_size 2, one hop "E3D3"; the rest is payload.
//
// A hand-built fixture would only prove the parser agrees with itself. This
// packet is the one that started the investigation: its code1 is exactly the
// code #fm-112 derives over its own payload, which is why the audit showed
// fm-112 as "not observed" for a repeater that was forwarding it.
const realTransportFloodPacket = "149209000041E3D3EC2D4481DA70893CD71B763958B064A9AAC011D54223FF8A0140CBB4093653BC61D67C960E3ECCE6639CC9FF1147AA6D0F9017"

func TestHMACInputsParsesRealPacket(t *testing.T) {
	payloadType, payload, code, ok := hmacInputs(realTransportFloodPacket)
	if !ok {
		t.Fatal("hmacInputs returned ok=false for a valid transport-flood packet")
	}
	if payloadType != 5 {
		t.Errorf("payloadType = %d, want 5 (GRP_TXT)", payloadType)
	}
	if code.String() != "9209" {
		t.Errorf("code = %q, want %q", code, "9209")
	}
	if len(payload) != 51 {
		t.Errorf("len(payload) = %d, want 51", len(payload))
	}
	if got := strings.ToUpper(hex.EncodeToString(payload[:4])); got != "EC2D4481" {
		t.Errorf("payload starts %q, want %q — offset walked wrong", got, "EC2D4481")
	}
}

func TestHMACInputsRejectsNonTransportRoutes(t *testing.T) {
	// A plain FLOOD packet carries no transport codes, so it has no code1 to
	// verify against. Returning ok=false rather than a zero code1 keeps the
	// caller from HMACing packets that can never match anything.
	//
	// Header 0x15 = route_type 1 (FLOOD), payload_type 5. No transport codes,
	// so the path byte follows the header directly.
	_, _, _, ok := hmacInputs("15" + "41" + "E3D3" + "AABBCC")
	if ok {
		t.Error("ok = true for a non-transport route, want false — there is no code1 to verify")
	}
}

func TestHMACInputsRejectsMalformed(t *testing.T) {
	for _, c := range []struct{ hex, why string }{
		{"", "empty"},
		{"zz", "not hex"},
		{"14", "header only, no transport codes"},
		{"1492090000", "transport codes but no path byte"},
		{"149209000041", "path byte claims one 2-byte hop, none present"},
		// pathByte 0xC0: upper two bits 11 -> hash_size 4, which firmware
		// reserves and isValidPathLen rejects even at hash_count 0
		// (cmd/server/decoder.go, mirroring Packet.cpp:13-18).
		{"1492090000C0" + strings.Repeat("00", 8), "hash_size 4 is reserved"},
	} {
		if _, _, _, ok := hmacInputs(c.hex); ok {
			t.Errorf("ok = true for %q (%s), want false", c.hex, c.why)
		}
	}
}

func TestRegionKeyCodeMatchesTheRealPacket(t *testing.T) {
	// The end-to-end arithmetic, against a packet whose true region is known.
	payloadType, payload, code, ok := hmacInputs(realTransportFloodPacket)
	if !ok {
		t.Fatal("setup: hmacInputs failed")
	}
	if got := KeyFor("fm-112").Code(payloadType, payload); got != code {
		t.Errorf("code of fm-112 = %q, want %q — this packet IS fm-112", got, code)
	}
	// Both spellings must agree: the key is SHA256 over "#name", and callers
	// hand us names with the '#' already stripped by RegionName.Key.
	if got := KeyFor("#fm-112").Code(payloadType, payload); got != code {
		t.Errorf("code of #fm-112 = %q, want %q — leading '#' must be optional", got, code)
	}
	// A region the repeater also declares, which this packet is NOT.
	if got := KeyFor("behss").Code(payloadType, payload); got == code {
		t.Errorf("code of behss = %q, must not equal fm-112's code", got)
	}
}

func TestRegionKeyCodeIsCaseSensitive(t *testing.T) {
	// The key is SHA256 over the raw bytes of "#name", so "#BEHSS" and
	// "#behss" are different regions. Folding case here would silently name
	// traffic for a region nobody configured.
	payloadType, payload, _, _ := hmacInputs(realTransportFloodPacket)
	if KeyFor("behss").Code(payloadType, payload) == KeyFor("BEHSS").Code(payloadType, payload) {
		t.Error("the code folded case — the key is a hash over raw bytes and must not")
	}
}

// buildVerifierFromPackets is a test helper: wraps raw hex strings as rows the
// verifier consumes, with ids 1..N in order.
func buildVerifierFromPackets(t *testing.T, hexes ...string) *Verifier {
	t.Helper()
	rows := make([]Candidate, 0, len(hexes))
	for i, h := range hexes {
		rows = append(rows, Candidate{ID: int64(i + 1), RawHex: h})
	}
	return NewVerifier(rows)
}

func TestVerifierNeedsTwoCorroboratingPackets(t *testing.T) {
	// One match is 1-in-65536 and must not be enough; a second makes it
	// (1/65536)^2. This threshold is the reason the approach is sound.
	v := buildVerifierFromPackets(t, realTransportFloodPacket)
	one := v.Evidence([]int64{1}, []string{"fm-112"})
	if one["fm-112"] != 1 {
		t.Fatalf("evidence = %v, want fm-112:1", one)
	}
	if got := Verified(one); len(got) != 0 {
		t.Errorf("verified = %v, want none - one corroborating packet is not evidence", got)
	}

	// The same packet twice under different ids: two distinct transmissions
	// both deriving to fm-112.
	v2 := buildVerifierFromPackets(t, realTransportFloodPacket, realTransportFloodPacket)
	two := v2.Evidence([]int64{1, 2}, []string{"fm-112"})
	if two["fm-112"] != 2 {
		t.Fatalf("evidence = %v, want fm-112:2", two)
	}
	got := Verified(two)
	if len(got) != 1 || got[0] != "fm-112" {
		t.Errorf("verified = %v, want [fm-112]", got)
	}
}

func TestVerifierIgnoresRegionsThatDoNotMatch(t *testing.T) {
	v := buildVerifierFromPackets(t, realTransportFloodPacket, realTransportFloodPacket)
	got := v.Evidence([]int64{1, 2}, []string{"behss", "be", "eu"})
	if len(got) != 0 {
		t.Errorf("evidence = %v, want empty - none of these regions is this packet", got)
	}
}

func TestVerifierSkipsUnparseablePackets(t *testing.T) {
	// A row whose raw_hex cannot be walked contributes nothing and must not
	// error the pass: one malformed row in the window would otherwise blank
	// the verification for every repeater.
	v := buildVerifierFromPackets(t, "AA", realTransportFloodPacket)
	got := v.Evidence([]int64{1, 2}, []string{"fm-112"})
	if got["fm-112"] != 1 {
		t.Errorf("evidence = %v, want fm-112:1 - the malformed row is skipped, the good one still counts", got)
	}
}

func TestVerifierCachesAcrossTargets(t *testing.T) {
	// The cost argument: work depends on (region, transmission), not on which
	// target asked. Two targets declaring the same region over the same packets
	// must not double the HMACs.
	v := buildVerifierFromPackets(t, realTransportFloodPacket, realTransportFloodPacket)
	v.Evidence([]int64{1, 2}, []string{"fm-112"})
	after := v.HMACs()
	v.Evidence([]int64{1, 2}, []string{"fm-112"})
	if v.HMACs() != after {
		t.Errorf("hmacCount %d -> %d on a repeat query, want unchanged - the cache is what keeps this inside rule 0", after, v.HMACs())
	}
}

func TestVerifierUnknownTxIDIsHarmless(t *testing.T) {
	// A target's UnmatchedTxIDs come from a different query than the verifier's
	// rows. They are taken in the same window, but a row pruned between the two
	// must degrade to "no evidence", not panic.
	v := buildVerifierFromPackets(t, realTransportFloodPacket)
	got := v.Evidence([]int64{1, 999}, []string{"fm-112"})
	if got["fm-112"] != 1 {
		t.Errorf("evidence = %v, want fm-112:1 - the unknown id contributes nothing", got)
	}
}

// BenchmarkVerifierAudit models a full audit refresh: every declared name
// against every unmatched packet, once, through the memo. The naive shape would
// be targets x names x packets; this asserts the memo keeps it at names x
// packets, which is what makes the feature affordable (AGENTS.md rule 0).
func BenchmarkVerifierAudit(b *testing.B) {
	const packets, names, targets = 400, 124, 205
	rows := make([]Candidate, 0, packets)
	txIDs := make([]int64, 0, packets)
	for i := 0; i < packets; i++ {
		rows = append(rows, Candidate{ID: int64(i + 1), RawHex: realTransportFloodPacket})
		txIDs = append(txIDs, int64(i+1))
	}
	declared := make([]string, 0, names)
	for i := 0; i < names; i++ {
		declared = append(declared, fmt.Sprintf("r%04d", i))
	}

	for b.Loop() {
		v := NewVerifier(rows)
		for t := 0; t < targets; t++ {
			v.Evidence(txIDs, declared)
		}
	}
}

// TestCapVerifyRegions bounds the other axis. A repeater's declared list
// arrives over MQTT from a companion app: handleClientRegions validates the
// target and each entry, but nothing limits how MANY entries a client may
// report, and every distinct name costs one pass over every unmatched packet.
// The longest genuine list on this network declares 21 regions.
func TestCapVerifyRegions(t *testing.T) {
	short := []string{"be", "nl", "eu"}
	if got := CapRegions(short); len(got) != 3 {
		t.Errorf("len = %d, want 3 — a normal list must pass through untouched", len(got))
	}
	long := make([]string, MaxRegionsPerTarget+10)
	for i := range long {
		long[i] = fmt.Sprintf("r%03d", i)
	}
	got := CapRegions(long)
	if len(got) != MaxRegionsPerTarget {
		t.Fatalf("len = %d, want the cap of %d", len(got), MaxRegionsPerTarget)
	}
	if got[0] != long[0] {
		t.Errorf("got[0] = %q, want %q — the cap keeps the first entries, it does not reorder", got[0], long[0])
	}
}

// BenchmarkVerifierStress runs the shape the cap allows, not the shape
// today's network produces. BenchmarkVerifierAudit models 400 packets;
// this one models a full sample, which is what an instance with few configured
// region keys actually hands the verifier.
func BenchmarkVerifierStress(b *testing.B) {
	const names, targets = 124, 205
	packets := MaxWindowPackets
	rows := make([]Candidate, 0, packets)
	txIDs := make([]int64, 0, packets)
	for i := 0; i < packets; i++ {
		rows = append(rows, Candidate{ID: int64(i + 1), RawHex: realTransportFloodPacket})
		txIDs = append(txIDs, int64(i+1))
	}
	declared := make([]string, 0, names)
	for i := 0; i < names; i++ {
		declared = append(declared, fmt.Sprintf("r%04d", i))
	}

	for b.Loop() {
		v := NewVerifier(rows)
		for t := 0; t < targets; t++ {
			v.Evidence(txIDs, declared)
		}
	}
}

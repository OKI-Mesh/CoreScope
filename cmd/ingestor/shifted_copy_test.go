package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// A shifted copy (#2569): the live RESPONSE pair from the packetpath tests. The
// corrupted copy's path byte read 0x36, so its hops D1 F9 AC ... are the clean
// payload's first bytes, and it decodes without error. Once the clean copy is
// known, those "hops" must not refresh a relay whose prefix is D1.
func TestInsertTransmissionShiftedCopyTouchesNoRelay(t *testing.T) {
	const (
		clean   = "0542796C78E4D1F9ACFAEE8BDBDF83D850F76525873E76D21C48FDC782471299FE794B6B27201D2AE231C7537D2E2FBFA27FB9FED4303903F62C37433EB5A9EF0CA636EE9A14F1EC8E63"
		corrupt = "0536EE6C78E4974AAA856C74D1F9ACFAEE8BDBDF83D850F76525873E76D21C48FDC782471299FE794B6B27201D2AE231C7537D2E2FBFA27FB9FED4303903F62C37433EB5A9EF0CA636EE9A14F1EC8E63"
	)
	relay := "d1aa" + strings.Repeat("0", 60)
	cleanAt := time.Date(2026, 11, 11, 5, 45, 23, 0, time.UTC)
	corruptAt := cleanAt.Add(15 * time.Second)
	silentSince := cleanAt.Add(-48 * time.Hour)

	pathJSON := func(raw string) string {
		hops, err := packetpath.DecodePathFromRawHex(raw)
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(hops)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	for _, cleanSeen := range []bool{true, false} {
		t.Run(fmt.Sprintf("clean copy seen %v", cleanSeen), func(t *testing.T) {
			store := newTestStore(t)
			ctx := t.Context()
			observerID := strings.Repeat("0b", 32)
			if err := store.UpsertObserver(ctx, observerID, ptr("observer-1"), "", nil); err != nil {
				t.Fatalf("UpsertObserver: %v", err)
			}
			seedRelayNode(t, store, relay, "D1 relay", silentSince)
			if err := store.RefreshResolver(ctx, cleanAt); err != nil {
				t.Fatalf("RefreshResolver: %v", err)
			}

			if cleanSeen {
				if _, err := store.InsertTransmission(ctx, &PacketData{
					RawHex: clean, Timestamp: cleanAt, ObserverID: observerID, Hash: "00000000000000c1",
					RouteType: types.RouteFlood, PayloadType: types.PayloadRESPONSE,
					PathJSON: pathJSON(clean), DecodedJSON: "{}",
				}); err != nil {
					t.Fatalf("InsertTransmission clean: %v", err)
				}
			}
			if _, err := store.InsertTransmission(ctx, &PacketData{
				RawHex: corrupt, Timestamp: corruptAt, ObserverID: observerID, Hash: "00000000000000c2",
				RouteType: types.RouteFlood, PayloadType: types.PayloadRESPONSE,
				PathJSON: pathJSON(corrupt), DecodedJSON: "{}",
			}); err != nil {
				t.Fatalf("InsertTransmission corrupt: %v", err)
			}

			// Without the clean copy nothing proves the frame corrupted, so the
			// relay is touched: the control that shows the fixture reaches the
			// touch at all.
			want := silentSince
			if !cleanSeen {
				want = corruptAt
			}
			if got := nodeLastSeen(t, store, relay); !got.Equal(want) {
				t.Errorf("relay last_seen = %v, want %v", got, want)
			}
		})
	}
}

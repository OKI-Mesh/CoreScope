package database_test

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// A message whose sender name carries a NUL arrives as the JSON escape \u0000.
// jsonb cannot hold it, so left in decoded_json it would fail the rollup's cast
// and stall every run at that day.
func TestRunHourlyRollupSurvivesAPacketWhoseTextCarriesANUL(t *testing.T) {
	db := dbtest.New(t)
	seedRollupFixture(t, db)
	at := time.Date(2026, 3, 2, 11, 0, 0, 0, time.UTC)
	_, isNew, err := db.CreateOrUpdateTransmission(t.Context(), transmissions.Input{
		Hash:             "aa09",
		RawHex:           "AA",
		RouteType:        types.RouteType(1),
		PayloadType:      types.PayloadType(5),
		DecodedJSON:      `{"channelHashHex":"3A","sender":"a\u0000b","text":"hi"}`,
		ChannelHash:      "3A",
		ChannelEncrypted: false,
	}, at)
	if err != nil || !isNew {
		t.Fatalf("transmission aa09: isNew=%v err=%v", isNew, err)
	}

	if _, err := db.RunHourlyRollup(t.Context(), rollupNow, rollupOptions); err != nil {
		t.Fatalf("the rollup stopped at a packet with a NUL escape in its text: %v", err)
	}

	got := rollupQueryStrings(t, db, `SELECT decoded_json FROM transmissions WHERE hash = 'aa09'`)
	if want := `{"channelHashHex":"3A","sender":"ab","text":"hi"}`; len(got) != 1 || got[0] != want {
		t.Errorf("stored decoded_json = %v, want [%s]", got, want)
	}
	senders := rollupQueryStrings(t, db, `SELECT format('%s|%s', channel_hash, sender) FROM channel_senders_daily WHERE sender = 'ab'`)
	if want := "3A|ab"; len(senders) != 1 || senders[0] != want {
		t.Errorf("channel_senders_daily = %v, want [%s]", senders, want)
	}
}

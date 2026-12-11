// Package dbtest builds test data for packages that use database.DB.
//
// Builders go through the real writers, return ids and fail the test on error.
// SeedObservationFanout is the one bulk seeder and uses raw SQL on purpose: its
// 30K-transmission fixture would take minutes through per-row writer calls.
// It still creates its observers through the real writer.
//
// dbtest imports database and types only; it must never import cmd/*.
package dbtest

import (
	"context"
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/dbconn"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/pgtest"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func ptr[T any](v T) *T { return &v }

// New returns a fresh, migrated database cloned from the package template.
// The pool is closed and the database dropped when the test ends, so callers
// must not close it themselves.
func New(tb testing.TB) *database.DB {
	tb.Helper()
	dsn := pgtest.NewDatabase(tb) // registers its own drop-database cleanup first
	dbConn, err := dbconn.OpenReadWrite(tb.Context(), dsn)
	if err != nil {
		tb.Fatalf("open database: %v", err)
	}
	db := database.New(dbConn)
	tb.Cleanup(func() { db.Close() }) // LIFO: pool closes before the database is dropped
	return db
}

// Observer creates (or updates) an observer through the real writer and
// returns its row id. The name defaults to the pubkey, which must be lowercase.
// firstSeen is passed as IngestNow, so it becomes observers.first_seen on creation.
func Observer(tb testing.TB, db *database.DB, pubkey, name, iata string, firstSeen, lastSeen time.Time) int64 {
	tb.Helper()
	var storedName *string
	if name != "" {
		storedName = &name
	}
	id, err := db.CreateOrUpdateObserver(tb.Context(), observers.Input{
		ID:        pubkey,
		Name:      storedName,
		IATA:      iata,
		LastSeen:  lastSeen,
		IngestNow: firstSeen,
	})
	if err != nil {
		tb.Fatalf("create observer %s: %v", pubkey, err)
	}
	return id
}

// ChannelTx creates a type-5 (channel) transmission first heard at firstSeen
// and returns its id. channel is the bare channel hash ("#name" or "3A").
func ChannelTx(tb testing.TB, db *database.DB, hash, channel, decodedJSON string, firstSeen time.Time) int64 {
	tb.Helper()
	id, isNew, err := db.CreateOrUpdateTransmission(tb.Context(), transmissions.Input{
		RawHex:      "AABB",
		Hash:        hash,
		RouteType:   types.RouteType(1),
		PayloadType: types.PayloadType(5),
		DecodedJSON: decodedJSON,
		ChannelHash: channel,
	}, firstSeen)
	if err != nil {
		tb.Fatalf("insert tx %s: %v", hash, err)
	}
	if !isNew {
		tb.Fatalf("tx %s already existed", hash)
	}
	return id
}

// EncryptedChannelTx is ChannelTx for a channel the ingestor could not decrypt.
func EncryptedChannelTx(tb testing.TB, db *database.DB, hash, channel, rawHex string, firstSeen time.Time) int64 {
	tb.Helper()
	id, isNew, err := db.CreateOrUpdateTransmission(tb.Context(), transmissions.Input{
		RawHex:           rawHex,
		Hash:             hash,
		RouteType:        types.RouteType(1),
		PayloadType:      types.PayloadType(5),
		DecodedJSON:      `{"type":"GRP_TXT","channelHashHex":"` + channel + `","decryptionStatus":"no_key"}`,
		ChannelHash:      channel,
		ChannelEncrypted: true,
	}, firstSeen)
	if err != nil {
		tb.Fatalf("insert encrypted tx %s: %v", hash, err)
	}
	if !isNew {
		tb.Fatalf("tx %s already existed", hash)
	}
	return id
}

// Observation records one RX observation of txID by observerID at `at`, with
// the given hops (none = zero-hop). A hop is either "prefix", which leaves it
// unresolved, or "prefix:pubkey", which resolves it to that node. The pubkey
// must belong to an existing node, otherwise the hop is stored as unresolved.
// Prefixes must already be lowercase hex.
func Observation(tb testing.TB, db *database.DB, txID, observerID int64, at time.Time, snr, rssi float64, hops ...string) {
	tb.Helper()
	prefixes := make([]string, len(hops))
	resolved := make([]*string, len(hops))
	for i, h := range hops {
		prefix, pubkey, hasResolved := strings.Cut(h, ":")
		prefixes[i] = prefix
		if hasResolved {
			pk := pubkey
			resolved[i] = &pk
		}
	}
	_, inserted, err := db.InsertObservationWithHops(tb.Context(), transmissions.ObservationInput{
		TransmissionID: txID,
		ObserverIdx:    ptr(observerID),
		Direction:      ptr("RX"),
		SNR:            ptr(snr),
		RSSI:           ptr(rssi),
		PathHash:       strings.Join(prefixes, ","),
		Timestamp:      at,
	}, prefixes, resolved)
	if err != nil {
		tb.Fatalf("insert observation: %v", err)
	}
	if !inserted {
		tb.Fatalf("expected observation to be inserted for tx %d", txID)
	}
}

// SeedTransmissions inserts numTx advert transmissions (hashes h00000001..),
// each with one observation by observer "obs1" and two hops, in one statement.
// Call it at most once per database: hashes are unique.
func SeedTransmissions(tb testing.TB, db *database.DB, numTx int) {
	tb.Helper()
	now := time.Now().UTC()
	observerID := Observer(tb, db, "obs1", "obs1", "", now, now)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= numTx; i++ {
		TxWithObservation(tb, db, observerID, transmissions.Input{
			RawHex:         "aabb",
			Hash:           fmt.Sprintf("h%08d", i),
			RouteType:      types.RouteType(0),
			PayloadType:    types.PayloadType(4),
			PayloadVersion: 1,
			DecodedJSON:    fmt.Sprintf(`{"pubKey":"pk%08d"}`, i),
		}, base.Add(time.Duration(i)*time.Minute), -10.0, -80.0, "aa", "bb")
	}
}

// SeedAgedPackets inserts numOld transmissions heard 48h ago (hashes old0..)
// and numRecent heard 30 minutes ago (hashes new0..), each with one observation
// by observer "obs1". For numRecent above 1800 the recent rows run into the future.
func SeedAgedPackets(tb testing.TB, db *database.DB, numRecent, numOld int) {
	tb.Helper()
	now := time.Now().UTC()
	observerID := Observer(tb, db, "obs1", "obs1", "", now, now)

	insert := func(hashPrefix, rawHex string, n int, start time.Time) {
		tb.Helper()
		for i := 0; i < n; i++ {
			TxWithObservation(tb, db, observerID, transmissions.Input{
				RawHex:         rawHex,
				Hash:           hashPrefix + strconv.Itoa(i),
				RouteType:      types.RouteType(0),
				PayloadType:    types.PayloadType(4),
				PayloadVersion: 1,
				DecodedJSON:    "{}",
			}, start.Add(time.Duration(i)*time.Second), -10.0, -80.0)
		}
	}
	insert("old", "aa", numOld, now.Add(-48*time.Hour))
	insert("new", "bb", numRecent, now.Add(-30*time.Minute))
}

// TxWithObservation inserts a transmission plus one observation by observerIdx
// carrying the given hop prefixes (all unresolved). It returns the transmission id.
func TxWithObservation(tb testing.TB, db *database.DB, observerIdx int64, in transmissions.Input, rx time.Time, snr, rssi float64, hops ...string) int64 {
	tb.Helper()
	ctx := context.Background()

	txID, _, err := db.CreateOrUpdateTransmission(ctx, in, rx)
	if err != nil {
		tb.Fatalf("dbtest: insert transmission %s: %v", in.Hash, err)
	}
	_, inserted, err := db.InsertObservationWithHops(ctx, transmissions.ObservationInput{
		TransmissionID: txID,
		ObserverIdx:    &observerIdx,
		SNR:            &snr,
		RSSI:           &rssi,
		Timestamp:      rx,
	}, hops, make([]*string, len(hops)))
	if err != nil {
		tb.Fatalf("dbtest: insert observation for %s: %v", in.Hash, err)
	}
	if !inserted {
		tb.Fatalf("dbtest: expected observation to be inserted for tx %d", txID)
	}
	return txID
}

// Node inserts a node through the real writer with last_seen = lastSeen.
func Node(tb testing.TB, db *database.DB, pubkey string, name string, role types.NodeRole, lastSeen time.Time) {
	tb.Helper()
	NodeWith(tb, db, nodes.Input{PublicKey: pubkey, Name: name, Role: role, RxTime: lastSeen})
}

// NodeWith inserts a node from a full NodeInput, for tests that need
// coordinates (Lat/Lon) or a specific RxTime.
func NodeWith(tb testing.TB, db *database.DB, in nodes.Input) {
	tb.Helper()
	if err := db.CreateOrUpdateNode(context.Background(), in); err != nil {
		tb.Fatalf("dbtest: create node %s: %v", in.PublicKey, err)
	}
}

// NodeAt inserts a node with coordinates through the real writer, with
// last_seen = lastSeen.
func NodeAt(tb testing.TB, db *database.DB, pubkey string, lat, lon float64, lastSeen time.Time) {
	tb.Helper()
	NodeWith(tb, db, nodes.Input{
		PublicKey: pubkey,
		Lat:       &lat,
		Lon:       &lon,
		RxTime:    lastSeen,
	})
}

// Advert inserts one ADVERT transmission (payload type 4) seen once by
// observerIdx with the given SNR and RSSI, through the real writers. Use
// TxWithObservation directly when a test needs hops or other transmission fields.
func Advert(tb testing.TB, db *database.DB, observerIdx int64, hash, rawHex string, route types.RouteType, decodedJSON string, at time.Time, snr, rssi float64) int64 {
	tb.Helper()
	return TxWithObservation(tb, db, observerIdx, transmissions.Input{
		RawHex:      rawHex,
		Hash:        hash,
		RouteType:   route,
		PayloadType: types.PayloadType(4), // ADVERT
		DecodedJSON: decodedJSON,
	}, at, snr, rssi)
}

// SeedObservationFanout inserts numTx transmissions (hashes h000001..), each
// heard by 1 to 5 of the observers obs1..obs5 (distinct per transmission, so the
// dedup index is satisfied) with the two-hop path aa,bb, in one statement.
// Timestamps ascend one minute apart and end at now, so the fixture does not age
// out of any retention window. Call it at most once per database.
func SeedObservationFanout(tb testing.TB, db *database.DB, numTx int) {
	tb.Helper()
	ctx := TestCtx(tb)
	now := time.Now().UTC().Truncate(time.Second)

	for i, name := range []string{"Alpha", "Bravo", "Charlie", "Delta", "Echo"} {
		Observer(tb, db, "obs"+strconv.Itoa(i+1), name, "", now, now)
	}

	_, err := db.Conn().Pool().Exec(ctx, `
		WITH t AS (
			INSERT INTO transmissions
				(raw_hex, hash, first_seen, route_type, payload_type, payload_version, decoded_json, last_seen)
			SELECT 'aabb', 'h' || lpad(i::text, 6, '0'),
			       $1::timestamptz - ($2::int - i) * interval '1 minute', 0, 4, 1,
			       '{"pubKey":"pk' || lpad(i::text, 6, '0') || '"}',
			       $1::timestamptz - ($2::int - i) * interval '1 minute'
			FROM generate_series(1, $2::int) AS i
			RETURNING id, first_seen
		)
		INSERT INTO observations
			(transmission_id, observer_idx, direction, snr, rssi, score, path_hash, timestamp, hop_prefixes)
		SELECT t.id, ob.id, 'RX',
		       -5.0 + j * 2.5,
		       -90.0 + j * 5.0,
		       5 - j,
		       'aa,bb',
		       t.first_seen,
		       ARRAY['aa', 'bb']
		FROM t
		CROSS JOIN LATERAL generate_series(0, (t.id % 5)::int) AS j
		JOIN observers ob ON ob.pubkey = 'obs' || (j + 1)`,
		now, numTx)
	if err != nil {
		tb.Fatalf("seed %d transmissions: %v", numTx, err)
	}
}

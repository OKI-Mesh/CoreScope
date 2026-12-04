package transmissions

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// PacketQuery holds filter params for packet listing.
type PacketQuery struct {
	Limit  int
	Offset int
	Order  string // "ASC" or "DESC"; anything else is treated as DESC

	Type  *int
	Route *int
	Hash  string
	Node  string // node name or pubkey; resolved by the DB layer
	Area  string // area key; filters by transmitting node's GPS position (store-only, ignored by the DB queries)

	Observers []string // observer pubkeys, trimmed and lowercased by the handler (was a comma-separated Observer string)
	Region    string

	// Channel is the channel_hash filter (#812). The handler strips the legacy
	// "enc_" prefix from the request value and sets ChannelEncrypted instead,
	// matching the channel_encrypted column.
	Channel          string
	ChannelEncrypted bool

	// Time bounds, parsed by the handler (see parsePacketTimeBound). RFC3339
	// input matches any observation in range (#1187 r2, inclusive); date-only
	// input compares t.first_seen strictly.
	ObsSince, ObsUntil              *time.Time
	FirstSeenAfter, FirstSeenBefore *time.Time

	ExpandObservations bool // store-only: include observation sub-maps in txToMap output
}

type Packet struct {
	ID               int64
	RawHex           string
	Hash             string
	FirstSeen        time.Time
	RouteType        types.RouteType
	PayloadType      types.PayloadType
	DecodedJSON      string
	ScopeName        *string
	FromPubkey       *string
	ObservationCount int

	// Representative observation (most path hops, ties by lowest id); nil fields when the transmission has none.
	ObserverPubkey *string
	ObserverName   *string
	ObserverIATA   string
	Direction      *string
	SNR, RSSI      *float64
	Score          *float64
	ObsTimestamp   *time.Time
	HopPrefixes    []string
}

type GroupedPacket struct {
	Hash          string    `db:"hash"`
	FirstSeen     time.Time `db:"first_seen"`
	RawHex        string    `db:"raw_hex"`
	DecodedJSON   string    `db:"decoded_json"`
	PayloadType   *int      `db:"payload_type"`
	RouteType     *int      `db:"route_type"`
	ScopeName     *string   `db:"scope_name"`
	Count         int       `db:"count"`
	ObserverCount int       `db:"observer_count"`
	Latest        time.Time `db:"latest"`
	ObserverID    *string   `db:"observer_id"` // observer pubkey
	ObserverName  *string   `db:"observer_name"`
	ObserverIATA  string    `db:"observer_iata"`
	SNR           *float64  `db:"snr"`
	RSSI          *float64  `db:"rssi"`
	HopPrefixes   []string  `db:"hop_prefixes"` // of the representative observation
	DistinctIATAs []string  `db:"distinct_iatas"`
}

type MultiNodePacketParams struct {
	Pubkeys []string // already resolved, lowercase
	Limit   int
	Offset  int
	Asc     bool
	Since   *time.Time
	Until   *time.Time
}

// Summary is a list row: the message, how many copies were heard,
// and the representative copy (most path hops, ties by lowest id; nil when
// there are none).
type Summary struct {
	Transmission
	ObservationCount int
	Representative   *Observation
}

// GroupText is one GRP_TXT transmission as the offline channel
// decrypt tool reads it: the raw frame plus the identifiers needed to report it.
type GroupText struct {
	ID    int64
	Hash  string
	Frame types.RawFrame
}

// Normalize applies the defaults and checks the page bounds. It returns the
// legal sort order: "ASC", or "DESC" for anything else.
func (q *PacketQuery) Normalize() (string, error) {
	if q.Limit <= 0 {
		q.Limit = 50
	}
	if q.Limit > math.MaxInt32 || q.Offset < 0 || q.Offset > math.MaxInt32 {
		return "", fmt.Errorf("packet page limit %d offset %d out of range", q.Limit, q.Offset)
	}
	if strings.EqualFold(q.Order, "ASC") {
		return "ASC", nil
	}
	return "DESC", nil
}

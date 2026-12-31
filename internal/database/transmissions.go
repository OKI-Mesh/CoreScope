package database

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/pgtext"
	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// CreateOrUpdateTransmission inserts the transmission, or finds the existing one
// with the same hash, and upserts the advertising node in the same transaction.
// isNew is false when the hash was already stored.
func (db *DB) CreateOrUpdateTransmission(ctx context.Context, data transmissions.Input, rxTime time.Time) (int64, bool, error) {
	hash := normalizeKey(data.Hash)
	if hash == "" {
		return 0, false, errors.New("transmission: empty hash")
	}
	frame, err := types.ParseRawFrame(data.RawHex)
	if err != nil {
		return 0, false, fmt.Errorf("transmission %s: %w", hash, err)
	}
	if data.PayloadVersion < 0 || data.PayloadVersion > math.MaxInt32 {
		return 0, false, fmt.Errorf("transmission %s: payload version %d out of range", hash, data.PayloadVersion)
	}

	var txID int64
	var isNew bool
	err = db.inTx(ctx, func(tx *DB) error {
		var from pgtype.Text
		var baseline *nodes.Baseline
		var advert nodes.Advert
		if data.Advert != nil {
			n := *data.Advert
			n.PublicKey = normalizeKey(n.PublicKey)
			if n.IngestNow.IsZero() {
				n.IngestNow = time.Now().UTC()
			}
			var err error
			baseline, err = tx.NodeHistoryBaseline(ctx, n.PublicKey)
			if err != nil {
				return err
			}
			if err := tx.CreateOrUpdateNode(ctx, n); err != nil {
				return fmt.Errorf("upsert advert node: %w", err)
			}
			advert = n.Advert(rxTime)
			from = pgtype.Text{String: n.PublicKey, Valid: true}
		}
		scopeName, scopeMatch := data.Scope()
		scopeName = pgtext.Limit(pgtext.Clean(scopeName), pgtext.MaxIndexed)
		if scopeName != "" {
			if err := tx.q.UpsertScope(ctx, pgdb.UpsertScopeParams{ScopeName: scopeName, SeenAt: rxTime}); err != nil {
				return fmt.Errorf("upsert scope: %w", err)
			}
		}
		row, err := tx.q.InsertTransmission(ctx, pgdb.InsertTransmissionParams{
			RawHex:           frame,
			Hash:             hash,
			FirstSeen:        rxTime,
			RouteType:        data.RouteType,
			PayloadType:      data.PayloadType,
			PayloadVersion:   int32(data.PayloadVersion),
			DecodedJson:      toPgText(data.StoredDecodedJSON()),
			ChannelHash:      toPgTextIfNotEmpty(pgtext.Limit(data.ChannelHash, pgtext.MaxIndexed)),
			ScopeName:        toPgTextIfNotEmpty(scopeName),
			ScopeMatch:       toPgTextIfNotEmpty(string(scopeMatch)),
			FromPubkey:       from,
			LastSeen:         rxTime,
			Code1:            toPgTextIfNotEmpty(data.Code1),
			Code2:            toPgTextIfNotEmpty(data.Code2),
			ChannelEncrypted: data.ChannelEncrypted,
		})
		if err != nil {
			return fmt.Errorf("insert transmission: %w", err)
		}
		txID, isNew = row.ID, row.Inserted
		if isNew && data.Advert != nil {
			if entry, record := advert.Entry(baseline); record {
				if err := tx.InsertNodeHistory(ctx, entry); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	return txID, isNew, nil
}

// BumpTransmissionLastSeen records that the transmission was heard again at rxTime.
func (db *DB) BumpTransmissionLastSeen(ctx context.Context, txID int64, rxTime time.Time) error {
	err := db.q.BumpTxLastSeen(ctx, pgdb.BumpTxLastSeenParams{
		LastSeen: rxTime,
		ID:       txID,
	})
	if err != nil {
		return fmt.Errorf("bump transmission %d last seen: %w", txID, err)
	}
	return nil
}

// PruneTransmissionsBatch deletes up to batchSize transmissions older than cutoff
// and returns how many it deleted. Call it until it returns 0.
func (db *DB) PruneTransmissionsBatch(ctx context.Context, cutoff time.Time, batchSize int32) (int64, error) {
	if batchSize < 1 {
		return 0, fmt.Errorf("prune transmissions: batch size %d must be at least 1", batchSize)
	}
	n, err := db.q.PruneTransmissionsBatch(ctx, pgdb.PruneTransmissionsBatchParams{
		Cutoff: cutoff, BatchSize: batchSize,
	})
	if err != nil {
		return 0, fmt.Errorf("prune transmissions: %w", err)
	}
	return n, nil
}

// CountFloodAdvertsForNode returns how many flood adverts pubkey originated
// strictly after since, scoped (TRANSPORT_FLOOD) or not. DIRECT (zero-hop)
// adverts are excluded.
func (db *DB) CountFloodAdvertsForNode(ctx context.Context, pubkey string, since time.Time) (int, error) {
	n, err := db.q.CountFloodAdvertsForNode(ctx, pgdb.CountFloodAdvertsForNodeParams{
		Pubkey:      pgtype.Text{String: normalizeKey(pubkey), Valid: true},
		PayloadType: types.PayloadADVERT,
		RouteTypes:  floodRoutes,
		Cutoff:      since,
	})
	if err != nil {
		return 0, fmt.Errorf("count flood adverts: %w", err)
	}
	return int(n), nil
}

// GetTransmissionIDByHash returns the id for hash (any case), or ErrNotFound.
func (db *DB) GetTransmissionIDByHash(ctx context.Context, hash string) (int64, error) {
	id, err := db.q.GetTransmissionbyHash(ctx, normalizeKey(hash))
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("get transmission id %q: %w", hash, err)
	}
	return id.ID, nil
}

func (db *DB) CountTransmissions(ctx context.Context) (int64, error) {
	n, err := db.q.CountTransmissions(ctx)
	if err != nil {
		return 0, fmt.Errorf("count transmissions: %w", err)
	}
	return n, nil
}

// QueryMultiNodePackets returns the page of packets originated by any of the
// pubkeys (any case), newest first unless Asc, and the total across all pages.
func (db *DB) QueryMultiNodePackets(ctx context.Context, p transmissions.MultiNodePacketParams) ([]transmissions.Packet, int64, error) {
	pubkeys := make([]string, 0, len(p.Pubkeys))
	for _, k := range p.Pubkeys {
		if k = normalizeKey(k); k != "" {
			pubkeys = append(pubkeys, k)
		}
	}
	if len(pubkeys) == 0 {
		return []transmissions.Packet{}, 0, nil
	}
	if p.Limit <= 0 {
		p.Limit = 50
	}
	if p.Limit > math.MaxInt32 || p.Offset < 0 || p.Offset > math.MaxInt32 {
		return nil, 0, fmt.Errorf("packet page limit %d offset %d out of range", p.Limit, p.Offset)
	}
	p.Pubkeys = pubkeys

	total, err := db.q.CountTransmissionsByFromPubkeys(ctx, pgdb.CountTransmissionsByFromPubkeysParams{
		Pubkeys: p.Pubkeys,
		Since:   toPgTimestamptzPtr(p.Since),
		Until:   toPgTimestamptzPtr(p.Until),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("count: %w", err)
	}

	ids, err := db.pageIDs(ctx, p)
	if err != nil {
		return nil, 0, err
	}
	rows, err := db.listPacketsByIDs(ctx, ids)
	if err != nil {
		return nil, 0, err
	}
	return rows, total, nil
}

func (db *DB) pageIDs(ctx context.Context, p transmissions.MultiNodePacketParams) ([]int64, error) {
	if p.Asc {
		return db.q.PageTransmissionIDsByFromPubkeysAsc(ctx, pgdb.PageTransmissionIDsByFromPubkeysAscParams{
			Pubkeys:   nonNil(p.Pubkeys),
			Since:     toPgTimestamptzPtr(p.Since),
			Until:     toPgTimestamptzPtr(p.Until),
			RowLimit:  int64(p.Limit),
			RowOffset: int64(p.Offset),
		})
	}
	return db.q.PageTransmissionIDsByFromPubkeysDesc(ctx, pgdb.PageTransmissionIDsByFromPubkeysDescParams{
		Pubkeys:   nonNil(p.Pubkeys),
		Since:     toPgTimestamptzPtr(p.Since),
		Until:     toPgTimestamptzPtr(p.Until),
		RowLimit:  int64(p.Limit),
		RowOffset: int64(p.Offset),
	})
}

// listPacketsByIDs hydrates ids into packets, preserving the order of ids.
func (db *DB) listPacketsByIDs(ctx context.Context, ids []int64) ([]transmissions.Packet, error) {
	if len(ids) == 0 {
		return []transmissions.Packet{}, nil
	}
	rows, err := db.q.ListPacketsByIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("list packets by ids: %w", err)
	}
	out := make([]transmissions.Packet, len(rows))
	for i, r := range rows {
		out[i] = transmissions.Packet{
			ID:               r.ID,
			RawHex:           types.RawFrame(r.RawHex).Hex(),
			Hash:             r.Hash,
			FirstSeen:        r.FirstSeen.UTC(),
			RouteType:        r.RouteType,
			PayloadType:      r.PayloadType,
			DecodedJSON:      r.DecodedJson,
			ScopeName:        scopeNameOf(r.ScopeName, r.ScopeMatch),
			FromPubkey:       fromPgText(r.FromPubkey),
			ObservationCount: int(r.ObservationCount),
			ObserverPubkey:   fromPgText(r.ObserverID),
			ObserverName:     fromPgText(r.ObserverName),
			ObserverIATA:     r.ObserverIata,
			Direction:        fromPgText(r.Direction),
			SNR:              fromPgFloat8(r.Snr),
			RSSI:             fromPgFloat8(r.Rssi),
			Score:            fromPgFloat8(r.Score),
			ObsTimestamp:     utcPtr(fromPgTimestamptz(r.ObsTimestamp)),
			HopPrefixes:      r.HopPrefixes,
		}
	}
	return out, nil
}

// packetFilter is a PacketQuery's filters in the form the packet-list queries
// take. Each list query has its own generated parameter struct, so the filter
// is built once here and copied into the one that is needed.
type packetFilter struct {
	payloadType      pgtype.Int4
	routeType        pgtype.Int4
	hash             pgtype.Text
	obsSince         pgtype.Timestamptz
	obsUntil         pgtype.Timestamptz
	firstSeenAfter   pgtype.Timestamptz
	firstSeenBefore  pgtype.Timestamptz
	fromPubkey       pgtype.Text
	channelHash      pgtype.Text
	channelEncrypted bool
	observers        []string
	region           pgtype.Text
}

// newPacketFilter resolves q.Node and normalizes the keys.
func (db *DB) newPacketFilter(ctx context.Context, q transmissions.PacketQuery) (packetFilter, error) {
	f := packetFilter{
		payloadType:      toPgInt4Ptr(q.Type),
		routeType:        toPgInt4Ptr(q.Route),
		obsSince:         toPgTimestamptzPtr(q.ObsSince),
		obsUntil:         toPgTimestamptzPtr(q.ObsUntil),
		firstSeenAfter:   toPgTimestamptzPtr(q.FirstSeenAfter),
		firstSeenBefore:  toPgTimestamptzPtr(q.FirstSeenBefore),
		channelHash:      toPgTextIfNotEmpty(q.Channel),
		channelEncrypted: q.ChannelEncrypted,
		observers:        nonNilStrings(normalizeKeys(q.Observers)),
		region:           toPgTextIfNotEmpty(q.Region),
	}
	if q.Hash != "" {
		f.hash = toPgText(normalizeKey(q.Hash))
	}
	if q.Node != "" {
		// #1143: exact match on the dedicated from_pubkey column instead of
		// LIKE-on-JSON substring (adversarial spoof + same-name false positives).
		// An unresolvable node still filters, and matches nothing.
		nodePK, err := db.ResolveNodePubkey(ctx, q.Node)
		if err != nil {
			return packetFilter{}, fmt.Errorf("resolve node %q: %w", q.Node, err)
		}
		f.fromPubkey = toPgText(nodePK)
	}
	return f, nil
}

func (f packetFilter) countParams() pgdb.CountPacketsParams {
	return pgdb.CountPacketsParams{
		PayloadType: f.payloadType, RouteType: f.routeType, Hash: f.hash,
		ObsSince: f.obsSince, ObsUntil: f.obsUntil,
		FirstSeenAfter: f.firstSeenAfter, FirstSeenBefore: f.firstSeenBefore,
		FromPubkey: f.fromPubkey, ChannelHash: f.channelHash, ChannelEncrypted: f.channelEncrypted,
		Observers: f.observers, Region: f.region,
	}
}

func (f packetFilter) idParams(offset, limit int64) pgdb.ListPacketIDsDescParams {
	return pgdb.ListPacketIDsDescParams{
		PayloadType: f.payloadType, RouteType: f.routeType, Hash: f.hash,
		ObsSince: f.obsSince, ObsUntil: f.obsUntil,
		FirstSeenAfter: f.firstSeenAfter, FirstSeenBefore: f.firstSeenBefore,
		FromPubkey: f.fromPubkey, ChannelHash: f.channelHash, ChannelEncrypted: f.channelEncrypted,
		Observers: f.observers, Region: f.region,
		RowOffset: offset, RowLimit: limit,
	}
}

func (f packetFilter) groupedParams(offset, limit int64) pgdb.ListGroupedPacketsParams {
	return pgdb.ListGroupedPacketsParams{
		PayloadType: f.payloadType, RouteType: f.routeType, Hash: f.hash,
		ObsSince: f.obsSince, ObsUntil: f.obsUntil,
		FirstSeenAfter: f.firstSeenAfter, FirstSeenBefore: f.firstSeenBefore,
		FromPubkey: f.fromPubkey, ChannelHash: f.channelHash, ChannelEncrypted: f.channelEncrypted,
		Observers: f.observers, Region: f.region,
		RowOffset: offset, RowLimit: limit,
	}
}

func (db *DB) QueryPackets(ctx context.Context, q transmissions.PacketQuery) ([]transmissions.Packet, int64, error) {
	order, err := q.Normalize()
	if err != nil {
		return nil, 0, err
	}
	f, err := db.newPacketFilter(ctx, q)
	if err != nil {
		return nil, 0, err
	}

	total, err := db.q.CountPackets(ctx, f.countParams())
	if err != nil {
		return nil, 0, fmt.Errorf("count packets: %w", err)
	}

	// #1345: order by ingest id, NOT first_seen. PR #1233 made first_seen=rxTime,
	// so buffered-then-uploaded observer packets with hours-old rxTime were
	// sorting to the top/middle and hiding fresh ingest. Ordering by id keeps
	// "latest activity" semantically equal to "what we ingested last".
	p := f.idParams(int64(q.Offset), int64(q.Limit))
	var ids []int64
	if order == "ASC" {
		ids, err = db.q.ListPacketIDsAsc(ctx, pgdb.ListPacketIDsAscParams(p))
	} else {
		ids, err = db.q.ListPacketIDsDesc(ctx, p)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("page packet ids: %w", err)
	}

	packets, err := db.listPacketsByIDs(ctx, ids)
	if err != nil {
		return nil, 0, fmt.Errorf("hydrate packets: %w", err)
	}
	return packets, total, nil
}

func (db *DB) QueryGroupedPackets(ctx context.Context, q transmissions.PacketQuery) ([]transmissions.GroupedPacket, int64, error) {
	if _, err := q.Normalize(); err != nil {
		return nil, 0, err
	}
	f, err := db.newPacketFilter(ctx, q)
	if err != nil {
		return nil, 0, err
	}

	total, err := db.q.CountPackets(ctx, f.countParams())
	if err != nil {
		return nil, 0, fmt.Errorf("count grouped packets: %w", err)
	}

	rows, err := db.q.ListGroupedPackets(ctx, f.groupedParams(int64(q.Offset), int64(q.Limit)))
	if err != nil {
		return nil, 0, fmt.Errorf("query grouped packets: %w", err)
	}
	out := make([]transmissions.GroupedPacket, len(rows))
	for i, r := range rows {
		payloadType, routeType := int(r.PayloadType), int(r.RouteType)
		out[i] = transmissions.GroupedPacket{
			Hash:          r.Hash,
			FirstSeen:     r.FirstSeen.UTC(),
			RawHex:        r.RawHex,
			DecodedJSON:   r.DecodedJson,
			PayloadType:   &payloadType,
			RouteType:     &routeType,
			ScopeName:     fromPgText(r.ScopeName),
			Count:         int(r.Count),
			ObserverCount: int(r.ObserverCount),
			Latest:        r.Latest.UTC(),
			ObserverID:    fromPgText(r.ObserverID),
			ObserverName:  fromPgText(r.ObserverName),
			ObserverIATA:  r.ObserverIata,
			SNR:           fromPgFloat8(r.Snr),
			RSSI:          fromPgFloat8(r.Rssi),
			HopPrefixes:   r.HopPrefixes,
			DistinctIATAs: r.DistinctIatas,
		}
	}
	return out, total, nil
}

// GetMaxTransmissionID returns the highest transmission id, or 0 if there are none.
func (db *DB) GetMaxTransmissionID(ctx context.Context) (int64, error) {
	id, err := db.q.GetMaxTransmissionID(ctx)
	if err != nil {
		return 0, fmt.Errorf("get max transmission id: %w", err)
	}
	return id, nil
}

// GetRecentTransmissionsForNode returns recent transmissions originated by a
// node, identified by exact pubkey match on the indexed from_pubkey column
// (#1143). The legacy `name` substring fallback was removed: it produced
// same-name false positives and an adversarial spoof path where any node
// could attribute its transmissions to a victim by naming itself with the
// victim's pubkey. Pubkey is unique by design — that's the whole point.
func (db *DB) GetRecentTransmissionsForNode(ctx context.Context, pubkey string, limit int) ([]transmissions.Packet, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, _, err := db.QueryMultiNodePackets(ctx, transmissions.MultiNodePacketParams{
		Pubkeys: []string{normalizeKey(pubkey)},
		Limit:   limit,
	})
	return rows, err
}

// ListUnmatchedTransmissions returns up to limit transmissions with an empty
// scope_name at or after since, on the given route types, newest first.
func (db *DB) ListUnmatchedTransmissions(ctx context.Context, since time.Time, routeTypes []types.RouteType, limit int) ([]scopes.Candidate, error) {
	if limit < 0 || limit > math.MaxInt32 {
		return nil, fmt.Errorf("unmatched transmissions limit %d out of range", limit)
	}
	rt := make([]int32, len(routeTypes))
	for i, v := range routeTypes {
		rt[i] = int32(v)
	}
	rows, err := db.q.ListUnmatchedTransmissions(ctx, pgdb.ListUnmatchedTransmissionsParams{
		Since:      since,
		RouteTypes: rt,
		RowLimit:   int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("list unmatched transmissions: %w", err)
	}
	out := make([]scopes.Candidate, 0, len(rows))
	for _, r := range rows {
		out = append(out, scopes.Candidate{ID: r.ID, RawHex: types.RawFrame(r.RawHex).Hex()})
	}
	return out, nil
}

// NthNewestTransmissionID returns the id of the nth newest transmission (1 is
// the newest) first seen at or after since, or ErrNotFound if there are fewer.
func (db *DB) NthNewestTransmissionID(ctx context.Context, since *time.Time, n int64) (int64, error) {
	if n < 1 {
		return 0, fmt.Errorf("nth newest transmission: n must be at least 1, got %d", n)
	}
	id, err := db.q.NthNewestTransmissionID(ctx, pgdb.NthNewestTransmissionIDParams{
		Since: toPgTimestamptzPtr(since),
		Skip:  n - 1,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("nth newest transmission id: %w", err)
	}
	return id, nil
}

// ListGroupTextTransmissions returns up to limit GRP_TXT transmissions with an
// id greater than afterID, oldest id first. Page by passing the last id back.
func (db *DB) ListGroupTextTransmissions(ctx context.Context, afterID int64, limit int) ([]transmissions.GroupText, error) {
	if limit < 1 || limit > math.MaxInt32 {
		return nil, fmt.Errorf("group text page limit %d out of range", limit)
	}
	rows, err := db.q.ListGroupTextTransmissions(ctx, pgdb.ListGroupTextTransmissionsParams{
		PayloadType: types.PayloadGRP_TXT,
		AfterID:     afterID,
		RowLimit:    int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("list group text transmissions: %w", err)
	}
	out := make([]transmissions.GroupText, 0, len(rows))
	for _, r := range rows {
		out = append(out, transmissions.GroupText{ID: r.ID, Hash: r.Hash, Frame: types.RawFrame(r.RawHex)})
	}
	return out, nil
}

// GetPacketByID returns one transmission with its representative observation,
// or ErrNotFound. It returns the same Packet the listings do.
func (db *DB) GetPacketByID(ctx context.Context, id int64) (*transmissions.Packet, error) {
	rows, err := db.listPacketsByIDs(ctx, []int64{id})
	if err != nil {
		return nil, fmt.Errorf("get packet %d: %w", id, err)
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	return &rows[0], nil
}

// GetPacketByHash is GetPacketByID for a transmission hash (any case).
func (db *DB) GetPacketByHash(ctx context.Context, hash string) (*transmissions.Packet, error) {
	id, err := db.GetTransmissionIDByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	return db.GetPacketByID(ctx, id)
}

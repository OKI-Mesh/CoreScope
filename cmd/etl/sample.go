package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/lora"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
	"github.com/OKI-Mesh/CoreScope/internal/types"
	"github.com/jackc/pgx/v5"
)

// sampleSize is how many random rows of each large table are compared.
const sampleSize = 300

// maxSampleDifferences is how many differences the error lists.
const maxSampleDifferences = 10

// sampleTransmissionQuery is the transmission query for one id.
var sampleTransmissionQuery = strings.Replace(transmissionColumnsQuery, "ORDER BY t.id", "WHERE t.id = ?", 1)

const sampleObservationQuery = `SELECT o.transmission_id, o.observer_idx, o.direction, o.snr, o.rssi, o.score,
	o.path_json, o.timestamp, o.resolved_path, o.raw_hex, t.raw_hex
FROM observations o JOIN transmissions t ON t.id = o.transmission_id WHERE o.id = ?`

// compareSamples reads a random sample of the loaded transmissions and
// observations back from the target and compares every column with what the
// source row should have become. The expected values are worked out here from
// the source row and, where a value depends on another table (a node, an
// observer), from the target's own rows, so a column written in the wrong
// position or a transformation that keeps the row count right is caught. The
// normalisations the load accounts for (NULL to -1, the enc_ prefix, text
// cleaning, derived paths) are applied to the expectation, not reported as
// differences. Any other difference fails the load.
func compareSamples(ctx context.Context, src *Source, tx pgx.Tx, report *Report) error {
	transmissionDiffs, transmissions, err := sampleTransmissions(ctx, src, tx)
	if err != nil {
		return err
	}
	observationDiffs, observations, err := sampleObservations(ctx, src, tx)
	if err != nil {
		return err
	}
	report.Add("validation: transmissions sampled", int64(transmissions))
	report.Add("validation: observations sampled", int64(observations))

	diffs := append(transmissionDiffs, observationDiffs...)
	if len(diffs) == 0 {
		return nil
	}
	listed := diffs
	if len(listed) > maxSampleDifferences {
		listed = listed[:maxSampleDifferences]
	}
	return fmt.Errorf("validate: the sampled comparison found %d differences between the source and the target:\n  %s",
		len(diffs), strings.Join(listed, "\n  "))
}

func sampleIDs(ctx context.Context, tx pgx.Tx, table string) ([]int64, error) {
	rows, err := tx.Query(ctx, fmt.Sprintf("SELECT id FROM %s ORDER BY random() LIMIT $1", pgx.Identifier{table}.Sanitize()), sampleSize)
	if err != nil {
		return nil, fmt.Errorf("sample %s ids: %w", table, err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("sample %s ids: %w", table, err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// show renders a value so a source expectation and a target value can be
// compared as text, with NULL, hex bytes and UTC times spelled one way.
func show(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case *string:
		if x == nil {
			return "NULL"
		}
		return strconv.Quote(*x)
	case string:
		return strconv.Quote(x)
	case *int64:
		if x == nil {
			return "NULL"
		}
		return strconv.FormatInt(*x, 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case *float64:
		if x == nil {
			return "NULL"
		}
		return strconv.FormatFloat(*x, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	case *time.Time:
		if x == nil {
			return "NULL"
		}
		return show(*x)
	case time.Time:
		return x.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
	case []byte:
		if x == nil {
			return "NULL"
		}
		return hex.EncodeToString(x)
	case types.RawFrame:
		return hex.EncodeToString(x)
	default:
		return fmt.Sprintf("%v", x)
	}
}

// differences lists the columns where the expected and the stored value differ.
func differences(table string, id int64, names []string, expected, stored []any) []string {
	var found []string
	for i, name := range names {
		if want, got := show(expected[i]), show(stored[i]); want != got {
			found = append(found, fmt.Sprintf("%s %d column %s: source gives %s, target holds %s", table, id, name, want, got))
		}
	}
	return found
}

var sampleTransmissionColumns = []string{"raw_hex", "hash", "first_seen", "route_type", "payload_type", "payload_version",
	"decoded_json", "created_at", "from_pubkey", "channel_hash", "channel_encrypted", "scope_name", "last_seen", "code1", "code2"}

func sampleTransmissions(ctx context.Context, src *Source, tx pgx.Tx) (diffs []string, sampled int, err error) {
	ids, err := sampleIDs(ctx, tx, "transmissions")
	if err != nil {
		return nil, 0, err
	}
	for _, id := range ids {
		var (
			sourceID                                                              int64
			rawHex, hash                                                          string
			firstSeen, createdAt                                                  any
			route, payload, version, storedLastSeen, observedLastSeen             sql.NullInt64
			decoded, fromPubkey, channelHash, scopeName, storedCode1, storedCode2 sql.NullString
		)
		if err := src.db.QueryRowContext(ctx, sampleTransmissionQuery, id).Scan(&sourceID, &rawHex, &hash, &firstSeen, &route, &payload,
			&version, &decoded, &fromPubkey, &createdAt, &channelHash, &scopeName, &storedLastSeen, &storedCode1, &storedCode2,
			&observedLastSeen); err != nil {
			return nil, 0, fmt.Errorf("sample: read source transmission %d: %w", id, err)
		}
		frame, err := types.ParseRawFrame(rawHex)
		if err != nil {
			return nil, 0, fmt.Errorf("sample: transmission %d raw_hex: %w", id, err)
		}
		first, _, err := parseTime(firstSeen)
		if err != nil {
			return nil, 0, fmt.Errorf("sample: transmission %d first_seen: %w", id, err)
		}
		created, createdOK, err := parseTime(createdAt)
		if err != nil || !createdOK {
			created = first
		}

		routeType, payloadType, payloadVersion := int64(-1), int64(-1), int64(0)
		if route.Valid {
			routeType = route.Int64
		}
		if payload.Valid {
			payloadType = payload.Int64
		}
		if version.Valid {
			payloadVersion = version.Int64
		}
		decodedJSON := ptr(cleanedText(decoded.String), decoded.Valid)

		key := fromPubkey.String
		if strings.TrimSpace(key) == "" && types.PayloadType(payloadType) == types.PayloadADVERT {
			key = advertPubKey(decodedJSON)
		}
		key = strings.ToLower(strings.TrimSpace(key))
		var fromKey *string
		if key != "" {
			var present bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM nodes WHERE public_key = $1)`, key).Scan(&present); err != nil {
				return nil, 0, fmt.Errorf("sample: look up node %s: %w", key, err)
			}
			if present {
				fromKey = &key
			}
		}

		channel, encrypted := splitChannelHash(channelHash)
		lastSeen := first
		switch {
		case storedLastSeen.Valid && storedLastSeen.Int64 > 0:
			lastSeen = time.Unix(storedLastSeen.Int64, 0).UTC()
		case observedLastSeen.Valid:
			lastSeen = time.Unix(observedLastSeen.Int64, 0).UTC()
		}
		if lastSeen.Before(first) {
			lastSeen = first
		}

		code1, code2 := ptr(storedCode1.String, storedCode1.Valid), ptr(storedCode2.String, storedCode2.Valid)
		if code1 == nil {
			if decoded1, decoded2, err := transportCodes(frame, types.RouteType(routeType)); err == nil && decoded1 != nil {
				code1, code2 = decoded1, decoded2
			}
		}

		expected := []any{[]byte(frame), hash, first, routeType, payloadType, payloadVersion, decodedJSON, created, fromKey,
			channel, encrypted, ptr(cleanedText(scopeName.String), scopeName.Valid), lastSeen, code1, code2}

		var (
			targetRaw                                 []byte
			targetHash                                string
			targetFirst, targetCreated, targetLast    time.Time
			targetRoute, targetPayload, targetVersion int64
			targetDecoded, targetFrom, targetChannel  *string
			targetEncrypted                           bool
			targetScope, targetCode1, targetCode2     *string
		)
		if err := tx.QueryRow(ctx, `SELECT raw_hex, hash, first_seen, route_type, payload_type, payload_version, decoded_json,
			created_at, from_pubkey, channel_hash, channel_encrypted, scope_key(scope_name, scope_match), last_seen, code1, code2
			FROM transmissions WHERE id = $1`, id).Scan(&targetRaw, &targetHash, &targetFirst, &targetRoute, &targetPayload,
			&targetVersion, &targetDecoded, &targetCreated, &targetFrom, &targetChannel, &targetEncrypted, &targetScope,
			&targetLast, &targetCode1, &targetCode2); err != nil {
			return nil, 0, fmt.Errorf("sample: read target transmission %d: %w", id, err)
		}
		stored := []any{targetRaw, targetHash, targetFirst, targetRoute, targetPayload, targetVersion, targetDecoded, targetCreated,
			targetFrom, targetChannel, targetEncrypted, targetScope, targetLast, targetCode1, targetCode2}
		diffs = append(diffs, differences("transmission", id, sampleTransmissionColumns, expected, stored)...)
		sampled++
	}
	return diffs, sampled, nil
}

// cleanedText is the text cleaning the load applies, without its report.
func cleanedText(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "�")
}

var sampleObservationColumns = []string{"transmission_id", "observer_idx", "direction", "snr", "rssi", "score", "path_hash",
	"timestamp", "hop_prefixes", "hop_nodes", "frame"}

func sampleObservations(ctx context.Context, src *Source, tx pgx.Tx) (diffs []string, sampled int, err error) {
	ids, err := sampleIDs(ctx, tx, "observations")
	if err != nil {
		return nil, 0, err
	}
	for _, id := range ids {
		var (
			transmissionID, timestamp             int64
			observerIdx                           sql.NullInt64
			direction, pathJSON, resolved, obsRaw sql.NullString
			txRaw                                 string
			snr, rssi, score                      sql.NullFloat64
		)
		if err := src.db.QueryRowContext(ctx, sampleObservationQuery, id).Scan(&transmissionID, &observerIdx, &direction, &snr, &rssi,
			&score, &pathJSON, &timestamp, &resolved, &obsRaw, &txRaw); err != nil {
			return nil, 0, fmt.Errorf("sample: read source observation %d: %w", id, err)
		}

		var observer *int64
		if observerIdx.Valid {
			var present bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM observers WHERE id = $1)`, observerIdx.Int64).Scan(&present); err != nil {
				return nil, 0, fmt.Errorf("sample: look up observer %d: %w", observerIdx.Int64, err)
			}
			if present {
				observer = &observerIdx.Int64
			}
		}

		hops := types.HopList{}
		if path := strings.TrimSpace(pathJSON.String); !pathJSON.Valid || path == "" || path == "[]" {
			frameHex := obsRaw.String
			if frameHex == "" {
				frameHex = txRaw
			}
			if derived, err := packetpath.DecodePathFromRawHex(frameHex); err == nil {
				for _, hop := range derived {
					hops = append(hops, strings.ToLower(hop))
				}
			}
		} else if parsed, ok := parseHops(path); ok {
			hops = parsed
		}
		var pathHash *string
		if hash := hops.Hash(); hash != "" {
			pathHash = &hash
		}

		hopNodes, err := sampleHopNodes(ctx, tx, resolved.String, len(hops))
		if err != nil {
			return nil, 0, err
		}

		var frame []byte
		if obsRaw.Valid && obsRaw.String != "" {
			observed, observedErr := types.ParseRawFrame(obsRaw.String)
			sent, sentErr := types.ParseRawFrame(txRaw)
			if observedErr == nil && sentErr == nil && !bytes.Equal(observed, sent) {
				frame = observed
			}
		}

		// The load stores the measured signal, so that is what the source row must
		// match.
		measured := lora.Signal{SNR: ptr(snr.Float64, snr.Valid), RSSI: ptr(rssi.Float64, rssi.Valid)}.Measured()
		expected := []any{transmissionID, observer, ptr(direction.String, direction.Valid), measured.SNR,
			measured.RSSI, ptr(score.Float64, score.Valid), pathHash, time.Unix(timestamp, 0).UTC(), []string(hops), hopNodes, frame}

		var (
			targetTx                           int64
			targetObserver                     *int64
			targetDirection                    *string
			targetSNR, targetRSSI, targetScore *float64
			targetHash                         *string
			targetTime                         time.Time
			targetPrefixes                     []string
			targetNodes                        []int32
			targetFrame                        []byte
		)
		if err := tx.QueryRow(ctx, `SELECT o.transmission_id, o.observer_idx, o.direction, o.snr, o.rssi, o.score, o.path_hash,
			o.timestamp, o.hop_prefixes, o.hop_nodes, f.frame
			FROM observations o LEFT JOIN observation_frames f ON f.observation_id = o.id WHERE o.id = $1`, id).Scan(&targetTx,
			&targetObserver, &targetDirection, &targetSNR, &targetRSSI, &targetScore, &targetHash, &targetTime, &targetPrefixes,
			&targetNodes, &targetFrame); err != nil {
			return nil, 0, fmt.Errorf("sample: read target observation %d: %w", id, err)
		}
		stored := []any{targetTx, targetObserver, targetDirection, targetSNR, targetRSSI, targetScore, targetHash, targetTime,
			targetPrefixes, targetNodes, targetFrame}
		diffs = append(diffs, differences("observation", id, sampleObservationColumns, expected, stored)...)
		sampled++
	}
	return diffs, sampled, nil
}

// sampleHopNodes works out hop_nodes the way the schema defines it, one node id
// per hop with 0 for a hop that resolved to no loaded node and an empty array
// when nothing resolved, but looks the ids up in the target's nodes table
// instead of the loader's in-memory map.
func sampleHopNodes(ctx context.Context, tx pgx.Tx, resolvedPath string, hopCount int) ([]int32, error) {
	if strings.TrimSpace(resolvedPath) == "" {
		return []int32{}, nil
	}
	var resolved []*string
	if err := json.Unmarshal([]byte(resolvedPath), &resolved); err != nil || len(resolved) != hopCount {
		return []int32{}, nil
	}
	ids := make([]int32, len(resolved))
	found := false
	for i, key := range resolved {
		if key == nil {
			continue
		}
		var id int32
		err := tx.QueryRow(ctx, `SELECT id FROM nodes WHERE public_key = $1`, strings.ToLower(strings.TrimSpace(*key))).Scan(&id)
		switch {
		case err == nil:
			ids[i], found = id, true
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return nil, fmt.Errorf("sample: look up node %s: %w", *key, err)
		}
	}
	if !found {
		return []int32{}, nil
	}
	return ids, nil
}

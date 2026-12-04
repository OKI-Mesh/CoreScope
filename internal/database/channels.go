package database

import (
	"context"
	"fmt"
	"github.com/OKI-Mesh/CoreScope/internal/channel"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
)

func (db *DB) CountChannelMessages(ctx context.Context, channelHash string, encrypted bool, regions []string) (int, error) {
	n, err := db.q.CountChannelMessages(ctx, pgdb.CountChannelMessagesParams{
		ChannelHash: channelHash,
		Encrypted:   encrypted,
		Regions:     nonNil(regions),
	})
	if err != nil {
		return 0, fmt.Errorf("count channel messages: %w", err)
	}
	return int(n), nil
}

// ListChannelMessages returns one page, oldest-first by latest observation.
func (db *DB) ListChannelMessages(ctx context.Context, channelHash string, encrypted bool, regions []string, limit, offset int) ([]channel.Message, error) {
	rows, err := db.q.ListChannelMessages(ctx, pgdb.ListChannelMessagesParams{
		ChannelHash: channelHash,
		Regions:     nonNil(regions),
		PageLimit:   int32(limit),
		PageOffset:  int32(offset),
		Encrypted:   encrypted,
	})
	if err != nil {
		return nil, fmt.Errorf("list channel messages: %w", err)
	}
	out := make([]channel.Message, len(rows))
	for i, r := range rows {
		m := channel.Message{
			TransmissionID: r.TransmissionID,
			Hash:           r.Hash,
			DecodedJSON:    r.DecodedJson,
			FirstSeen:      r.FirstSeen.UTC(),
			Repeats:        int(r.Repeats),
			HopCount:       int(r.HopCount),
			LatestSeen:     r.LatestSeen.UTC(),
		}
		m.ScopeName = scopeNameOf(r.ScopeName, r.ScopeMatch)
		if r.Snr.Valid {
			m.SNR = &r.Snr.Float64
		}
		if r.ObserverPubkey.Valid {
			m.ObserverPubkey = &r.ObserverPubkey.String
		}
		if r.ObserverName.Valid {
			m.ObserverName = &r.ObserverName.String
		}
		out[i] = m
	}
	return out, nil
}

// nonNil keeps pgx from sending NULL for an empty filter. The SQL also
// COALESCEs, so this is belt and braces.
func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func (db *DB) ListChannelSummaries(ctx context.Context, regions []string) ([]channel.Summary, error) {
	rows, err := db.q.ListChannelSummaries(ctx, nonNil(regions))
	if err != nil {
		return nil, fmt.Errorf("list channel summaries: %w", err)
	}
	out := make([]channel.Summary, len(rows))
	for i, r := range rows {
		out[i] = channel.Summary{
			ChannelHash:  r.ChannelHash,
			MessageCount: int(r.MsgCount),
			LastActivity: r.LastActivity.UTC(),
			SampleJSON:   fromPgText(r.SampleJson),
		}
	}
	return out, nil
}

func (db *DB) ListEncryptedChannelSummaries(ctx context.Context, regions []string) ([]channel.EncryptedSummary, error) {
	rows, err := db.q.ListEncryptedChannelSummaries(ctx, nonNil(regions))
	if err != nil {
		return nil, fmt.Errorf("list encrypted channel summaries: %w", err)
	}
	out := make([]channel.EncryptedSummary, len(rows))
	for i, r := range rows {
		out[i] = channel.EncryptedSummary{
			ChannelHash:  r.ChannelHash,
			MessageCount: int(r.MsgCount),
			LastActivity: r.LastActivity.UTC(),
		}
	}
	return out, nil
}

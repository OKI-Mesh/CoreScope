package database

import (
	"math"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/pgtext"
	"github.com/jackc/pgx/v5/pgtype"
)

func fromPgText(v pgtype.Text) *string {
	if !v.Valid {
		return nil
	}
	return &v.String
}

// toPgText is always valid, including for the empty string.
func toPgText(v string) pgtype.Text {
	return pgtype.Text{String: pgtext.Clean(v), Valid: true}
}

func toPgFloat8Ptr(v *float64) pgtype.Float8 {
	if v == nil {
		return pgtype.Float8{}
	}
	return pgtype.Float8{Float64: *v, Valid: true}
}

// toPgInt4Ptr converts to a 32-bit column. A value outside the 32-bit range is
// not a valid reading for any column that uses this, so it becomes NULL.
func toPgInt4Ptr(v *int) pgtype.Int4 {
	if v == nil || *v > math.MaxInt32 || *v < math.MinInt32 {
		return pgtype.Int4{}
	}
	return pgtype.Int4{Int32: int32(*v), Valid: true}
}

// toPgInt8FromInt converts to a BIGINT column. Every int fits.
func toPgInt8FromInt(v *int) pgtype.Int8 {
	if v == nil {
		return pgtype.Int8{}
	}
	return pgtype.Int8{Int64: int64(*v), Valid: true}
}

func toPgInt8Ptr(v *int64) pgtype.Int8 {
	if v == nil {
		return pgtype.Int8{}
	}
	return pgtype.Int8{Int64: *v, Valid: true}
}

func toPgBoolPtr(v *bool) pgtype.Bool {
	if v == nil {
		return pgtype.Bool{}
	}
	return pgtype.Bool{Bool: *v, Valid: true}
}

func toPgTextPtr(v *string) pgtype.Text {
	if v == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: pgtext.Clean(*v), Valid: true}
}

// toPgTextIfNotEmpty maps text that is empty once cleaned to NULL.
func toPgTextIfNotEmpty(s string) pgtype.Text {
	s = pgtext.Clean(s)
	if s == "" {
		return pgtype.Text{}
	}
	return pgtype.Text{String: s, Valid: true}
}

// scopeNameOf is the scope of a stored transmission as callers see it: nil for a
// packet that carries no scope, the region name for a matched one, and a pointer
// to "" for a transport-scoped packet whose region could not be named.
func scopeNameOf(name, match pgtype.Text) *string {
	if !match.Valid {
		return nil
	}
	s := name.String
	return &s
}

func fromPgFloat8(v pgtype.Float8) *float64 {
	if !v.Valid {
		return nil
	}
	return &v.Float64
}

// fromPgInt8ToInt is nil for NULL.
func fromPgInt8ToInt(v pgtype.Int8) *int {
	if !v.Valid {
		return nil
	}
	n := int(v.Int64)
	return &n
}

func fromPgInt8(v pgtype.Int8) *int64 {
	if !v.Valid {
		return nil
	}
	return &v.Int64
}

// fromPgTimestamptz is nil for NULL and for infinite timestamps; otherwise UTC.
func fromPgTimestamptz(v pgtype.Timestamptz) *time.Time {
	if !v.Valid || v.InfinityModifier != pgtype.Finite {
		return nil
	}
	t := v.Time.UTC()
	return &t
}

// fromPgInt4 is nil for NULL.
func fromPgInt4(v pgtype.Int4) *int {
	if !v.Valid {
		return nil
	}
	n := int(v.Int32)
	return &n
}

func utcPtr(v *time.Time) *time.Time {
	if v == nil {
		return nil
	}
	u := v.UTC()
	return &u
}

func toPgTimestamptzPtr(p *time.Time) pgtype.Timestamptz {
	if p == nil {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: *p, Valid: true}
}

// nonNilStrings returns s, or an empty slice when s is nil, so it is stored as an
// empty array and not as NULL.
func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return pgtext.CleanAll(s)
}

package transmissions

import (
	"math"
	"testing"
)

func TestPacketQueryNormalize(t *testing.T) {
	good := []struct {
		name      string
		in        PacketQuery
		wantOrder string
		wantLimit int
	}{
		{"defaults", PacketQuery{}, "DESC", 50},
		{"ascending, any case", PacketQuery{Order: "asc", Limit: 7}, "ASC", 7},
		{"descending", PacketQuery{Order: "DESC", Limit: 7}, "DESC", 7},
		{"anything else is descending", PacketQuery{Order: "id; DROP TABLE x", Limit: 7}, "DESC", 7},
		{"negative limit gets the default", PacketQuery{Limit: -3}, "DESC", 50},
	}
	for _, tc := range good {
		t.Run(tc.name, func(t *testing.T) {
			q := tc.in
			order, err := q.Normalize()
			if err != nil {
				t.Fatal(err)
			}
			if order != tc.wantOrder || q.Limit != tc.wantLimit {
				t.Errorf("want order %s and limit %d, got %s and %d", tc.wantOrder, tc.wantLimit, order, q.Limit)
			}
		})
	}

	for _, q := range []PacketQuery{{Offset: -1}, {Limit: math.MaxInt32 + 1}, {Offset: math.MaxInt32 + 1}} {
		if _, err := q.Normalize(); err == nil {
			t.Errorf("limit %d offset %d: want an error", q.Limit, q.Offset)
		}
	}
}

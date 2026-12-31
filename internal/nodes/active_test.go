package nodes

import (
	"testing"
	"time"
)

func TestActiveSince(t *testing.T) {
	cutoff := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	list := []Node{
		{PublicKey: "aa", LastSeen: cutoff.Add(-time.Second)},
		{PublicKey: "bb", LastSeen: cutoff},
		{PublicKey: "cc", LastSeen: cutoff.Add(time.Hour)},
		{PublicKey: "dd", LastSeen: cutoff.Add(-90 * 24 * time.Hour)},
	}
	got := ActiveSince(list, cutoff)
	want := []string{"bb", "cc"}
	if len(got) != len(want) {
		t.Fatalf("ActiveSince kept %d nodes, want %d: %+v", len(got), len(want), got)
	}
	for i, key := range want {
		if got[i].PublicKey != key {
			t.Errorf("node %d = %s, want %s", i, got[i].PublicKey, key)
		}
	}
}

func TestActiveSinceEmpty(t *testing.T) {
	if got := ActiveSince(nil, time.Now()); got == nil || len(got) != 0 {
		t.Errorf("ActiveSince(nil) = %#v, want an empty, non-nil slice", got)
	}
}

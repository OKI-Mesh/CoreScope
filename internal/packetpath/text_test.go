package packetpath_test

import (
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

func TestLastHopOfAStoredPath(t *testing.T) {
	cases := []struct {
		name, in, want string
	}{
		{"empty array", "[]", ""},
		{"empty string", "", ""},
		{"single hop", `["A4"]`, "A4"},
		{"two hops", `["A4","F1"]`, "F1"},
		{"two-byte hops", `["A433","1403"]`, "1403"},
		{"long path", `["66","E8","EA","DE","7C","CA"]`, "CA"},
		{"unterminated", `["A4`, ""},
		{"not json", "garbage", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := packetpath.LastHop(tc.in); got != tc.want {
				t.Fatalf("LastHop(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestNextHopWalksAStoredPathInOrder(t *testing.T) {
	path := `["A4","F1BB","06"]`
	var got []string
	for pos := 0; ; {
		hop, next, ok := packetpath.NextHop(path, pos)
		if !ok {
			break
		}
		got = append(got, hop)
		pos = next
	}
	want := []string{"A4", "F1BB", "06"}
	if len(got) != len(want) {
		t.Fatalf("hops = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("hops = %q, want %q", got, want)
		}
	}
}

func TestNextHopStopsAtAnEmptyOrUnterminatedPath(t *testing.T) {
	for _, path := range []string{"", "[]", `["A4`} {
		if hop, _, ok := packetpath.NextHop(path, 0); ok {
			t.Errorf("NextHop(%q) = %q, want no hop", path, hop)
		}
	}
}

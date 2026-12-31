package scopes_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/scopes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// The expected codes were computed outside Go (Python hashlib and hmac) from the
// definition: key = SHA256("#name")[:16], code = first two HMAC-SHA256 bytes,
// low byte first, over the payload type byte and the payload.
var payload = []byte{1, 2, 3, 4, 5}

func TestCodeOfAKnownRegionAndPayload(t *testing.T) {
	for _, c := range []struct {
		name    types.RegionName
		payload types.PayloadType
		want    string
	}{
		{"#belgium", 5, "7468"},
		{"belgium", 5, "7468"},
		{"#eu", 5, "688A"},
		{"cvg", 5, "2259"},
		{"CVG", 5, "2B3F"},
		{"#belgium", 4, "E119"},
	} {
		if got := scopes.KeyFor(c.name).Code(c.payload, payload).String(); got != c.want {
			t.Errorf("%s type %d: code %s, want %s", c.name, c.payload, got, c.want)
		}
	}
}

func TestParseCodeRoundTripsAndRejectsBadInput(t *testing.T) {
	code, ok := scopes.ParseCode("7468")
	if !ok || code != 0x6874 || code.String() != "7468" {
		t.Errorf("ParseCode(7468) = %#x, %v, string %s", uint16(code), ok, code)
	}
	for _, bad := range []string{"", "746", "74680", "zz00"} {
		if _, ok := scopes.ParseCode(bad); ok {
			t.Errorf("ParseCode(%q) accepted", bad)
		}
	}
}

func TestDecideNamesTheOneMatchingRegion(t *testing.T) {
	keys := scopes.NewKeys([]types.RegionName{"#belgium", "eu", "#belgium", ""})
	if keys.Len() != 2 {
		t.Fatalf("Len = %d, want 2 (a repeat and an empty name are ignored)", keys.Len())
	}
	got := keys.Decide(5, payload, "7468")
	if got.Name != "#belgium" || got.Reason != scopes.ReasonUnique || !slices.Equal(got.Candidates, []string{"#belgium"}) {
		t.Errorf("Decide = %+v", got)
	}
	none := keys.Decide(5, payload, "0000")
	if none.Name != "" || none.Reason != scopes.ReasonNone {
		t.Errorf("no-scope code: %+v", none)
	}
	if got := keys.Decide(5, nil, "7468"); got.Reason != scopes.ReasonNone {
		t.Errorf("empty payload: %+v", got)
	}
}

func TestWithDerivedAddsLegalNamesAndReplacesEarlierOnes(t *testing.T) {
	configured := scopes.NewKeys([]types.RegionName{"#belgium"})
	withCVG, added := configured.WithDerived([]string{"cvg", "bad name", "*", "belgium", "cvg"})
	if !slices.Equal(added, []string{"#cvg"}) || withCVG.Len() != 2 {
		t.Fatalf("added %v, Len %d", added, withCVG.Len())
	}
	if got := withCVG.Decide(5, payload, "2259"); got.Name != "#cvg" {
		t.Errorf("derived region not found: %+v", got)
	}
	again, _ := withCVG.WithDerived([]string{"eu"})
	if got := again.Decide(5, payload, "2259"); got.Reason != scopes.ReasonNone {
		t.Errorf("a region no longer declared still matches: %+v", got)
	}
	if configured.Len() != 1 {
		t.Errorf("WithDerived changed the receiver: Len %d", configured.Len())
	}
}

// Two regions whose codes collide for one payload. The pair was found by
// searching names until two produced the same code for this payload.
func TestDecidePrefersTheConfiguredRegionOverADerivedOneAndAbstainsOtherwise(t *testing.T) {
	a, b := collidingNames(t)
	code := scopes.KeyFor(a).Code(5, payload).String()

	derivedOnly, _ := scopes.NewKeys(nil).WithDerived([]string{string(a), string(b)})
	if got := derivedOnly.Decide(5, payload, code); got.Name != "" || got.Reason != scopes.ReasonAmbiguous || len(got.Candidates) != 2 {
		t.Errorf("two derived: %+v", got)
	}
	mixed, _ := scopes.NewKeys([]types.RegionName{a}).WithDerived([]string{string(b)})
	if got := mixed.Decide(5, payload, code); got.Name != "#"+string(a) || got.Reason != scopes.ReasonExplicitOverDerived {
		t.Errorf("one configured, one derived: %+v", got)
	}
	both := scopes.NewKeys([]types.RegionName{a, b})
	if got := both.Decide(5, payload, code); got.Name != "" || got.Reason != scopes.ReasonAmbiguous {
		t.Errorf("two configured: %+v", got)
	}
}

func collidingNames(t *testing.T) (types.RegionName, types.RegionName) {
	t.Helper()
	seen := map[scopes.Code]types.RegionName{}
	for i := 0; i < 200000; i++ {
		name := types.RegionName("r" + strconv.Itoa(i))
		code := scopes.KeyFor(name).Code(5, payload)
		if other, ok := seen[code]; ok {
			return other, name
		}
		seen[code] = name
	}
	t.Fatal("no collision found")
	return "", ""
}

func TestHasConfiguredAndNamesTellTheTiersApart(t *testing.T) {
	keys, _ := scopes.NewKeys([]types.RegionName{"#be"}).WithDerived([]string{"behss", "be"})
	if !slices.Equal(keys.Names(), []string{"#be", "#behss"}) {
		t.Fatalf("Names = %v, want [#be #behss]", keys.Names())
	}
	if !keys.Has("#behss") || keys.Has("#nl") {
		t.Errorf("Has: #behss = %v, #nl = %v", keys.Has("#behss"), keys.Has("#nl"))
	}
	if !keys.Configured("#be") || keys.Configured("#behss") {
		t.Errorf("Configured: #be = %v (want true), #behss = %v (want false: a derived key is not operator config)", keys.Configured("#be"), keys.Configured("#behss"))
	}
}

func TestWithDerivedKeepsAConfiguredRegionConfiguredWhenAlsoDeclared(t *testing.T) {
	keys, added := scopes.NewKeys([]types.RegionName{"#be"}).WithDerived([]string{"be"})
	if len(added) != 0 || keys.Len() != 1 || !keys.Configured("#be") {
		t.Errorf("added %v, Len %d, Configured(#be) = %v", added, keys.Len(), keys.Configured("#be"))
	}
}

func TestAKeysHeldByAReaderDoesNotChangeWhenAReplacementIsBuilt(t *testing.T) {
	held, _ := scopes.NewKeys(nil).WithDerived([]string{"aa"})
	_, _ = held.WithDerived([]string{"bb"})
	if !held.Has("#aa") || held.Has("#bb") {
		t.Errorf("held keys changed: %v", held.Names())
	}
}

func BenchmarkDecide(b *testing.B) {
	payload := make([]byte, 51)
	for i := range payload {
		payload[i] = byte(i)
	}
	for _, n := range []int{16, 58, 180, 314} {
		b.Run("keys="+strconv.Itoa(n), func(b *testing.B) {
			regions := make([]types.RegionName, n)
			for i := range regions {
				regions[i] = types.RegionName("r" + strconv.Itoa(i))
			}
			keys := scopes.NewKeys(regions)
			code := scopes.KeyFor("r0").Code(5, payload).String()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = keys.Decide(5, payload, code)
			}
		})
	}
}

func TestParseRegionListDropsBlanksAndIsNeverNil(t *testing.T) {
	if got := scopes.ParseRegionList(" a, ,b,,c "); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("got %q", got)
	}
	if got := scopes.ParseRegionList(""); got == nil || len(got) != 0 {
		t.Errorf("empty list = %#v, want empty and non-nil", got)
	}
}

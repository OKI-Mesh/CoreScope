package scopes_test

import (
	"slices"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

func declaration(regions ...string) scopes.Declaration {
	return scopes.Declaration{Regions: regions}
}

func TestDeclarationStateNamesTheFourShapes(t *testing.T) {
	tests := []struct {
		name string
		d    scopes.Declaration
		want scopes.ConfigState
	}{
		{"named regions and wildcard", declaration("be", "*"), scopes.StateFull},
		{"wildcard only", declaration("*"), scopes.StateNoScopes},
		{"named regions only", declaration("be"), scopes.StateNoUnscoped},
		{"answered with an empty list", declaration(), scopes.StateNoFlood},
		{"hash-prefixed region", declaration("#be"), scopes.StateNoUnscoped},
		{"hash-prefixed wildcard", declaration("#be", "#*"), scopes.StateFull},
		{"hash-prefixed wildcard alone", declaration("#*"), scopes.StateNoScopes},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.d.State(); got != tt.want {
				t.Errorf("State() of %v = %q, want %q", tt.d.Regions, got, tt.want)
			}
		})
	}
}

func TestDeclarationNamedKeysTheRegionsAndLeavesOutTheWildcard(t *testing.T) {
	d := declaration("#be", "*", "nl", "#*", "#BE-van")
	if got, want := d.Named(), []string{"be", "nl", "BE-van"}; !slices.Equal(got, want) {
		t.Errorf("Named() = %v, want %v", got, want)
	}
	if !d.Wildcard() {
		t.Error("Wildcard() = false, want true")
	}
	if got := declaration().Named(); got == nil || len(got) != 0 {
		t.Errorf("Named() of an empty answer = %#v, want an empty non-nil slice", got)
	}
	if declaration("be").Wildcard() {
		t.Error("Wildcard() = true for a list with no wildcard")
	}
}

func TestStateWithoutAnswerReadsTransportedScopes(t *testing.T) {
	if got := scopes.StateWithoutAnswer([]string{"#be"}); got != scopes.StateObserved {
		t.Errorf("observed traffic = %q, want %q", got, scopes.StateObserved)
	}
	if got := scopes.StateWithoutAnswer(nil); got != scopes.StateNone {
		t.Errorf("nothing seen = %q, want %q", got, scopes.StateNone)
	}
}

func TestIsWildcardAcceptsBothSpellings(t *testing.T) {
	for _, region := range []string{"*", "#*"} {
		if !scopes.IsWildcard(region) {
			t.Errorf("IsWildcard(%q) = false, want true", region)
		}
	}
	for _, region := range []string{"", "be", "#be", "**"} {
		if scopes.IsWildcard(region) {
			t.Errorf("IsWildcard(%q) = true, want false", region)
		}
	}
}

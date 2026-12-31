package transmissions

import (
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/scopes"
)

func TestInputScope(t *testing.T) {
	empty := ""
	region := "BEL"
	tests := []struct {
		name      string
		in        Input
		wantName  string
		wantMatch scopes.Reason
	}{
		{"no scope stores nothing", Input{}, "", ""},
		{"no scope keeps a match the caller set", Input{ScopeMatch: scopes.ReasonNone}, "", scopes.ReasonNone},
		{"a named region is unique", Input{ScopeName: &region}, "BEL", scopes.ReasonUnique},
		{"a blank region is none", Input{ScopeName: &empty}, "", scopes.ReasonNone},
		{"a caller's outcome wins over the derived one", Input{ScopeName: &region, ScopeMatch: scopes.ReasonAmbiguous}, "BEL", scopes.ReasonAmbiguous},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name, match := tc.in.Scope()
			if name != tc.wantName || match != tc.wantMatch {
				t.Errorf("Scope() = (%q, %q), want (%q, %q)", name, match, tc.wantName, tc.wantMatch)
			}
		})
	}
}

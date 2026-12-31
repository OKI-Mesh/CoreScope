package pgtext_test

import (
	"reflect"
	"testing"
	"unicode/utf8"

	"github.com/OKI-Mesh/CoreScope/internal/pgtext"
)

func TestClean(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"plain text is unchanged", "Alpha Node", "Alpha Node"},
		{"empty", "", ""},
		{"a NUL byte is removed", "be\x00lml\x00\x00", "belml"},
		{"invalid UTF-8 becomes the replacement character", "ab\xffcd", "ab\uFFFDcd"},
		{"a truncated multi-byte character", "caf\xc3", "caf\uFFFD"},
		{"valid multi-byte text is unchanged", "Café ☃", "Café ☃"},
	}
	for _, c := range cases {
		if got := pgtext.Clean(c.in); got != c.want {
			t.Errorf("%s: Clean(%q) = %q, want %q", c.name, c.in, got, c.want)
		}
	}
}

func TestCleanAll(t *testing.T) {
	if got := pgtext.CleanAll(nil); got != nil {
		t.Errorf("CleanAll(nil) = %v, want nil", got)
	}
	got := pgtext.CleanAll([]string{"a\x00", "b"})
	if want := []string{"a", "b"}; !reflect.DeepEqual(got, want) {
		t.Errorf("CleanAll = %q, want %q", got, want)
	}
}

func TestLimitDoesNotSplitACharacter(t *testing.T) {
	in := "ab☃cd"
	for max := 0; max <= len(in)+1; max++ {
		got := pgtext.Limit(in, max)
		if len(got) > max {
			t.Errorf("Limit(%q, %d) = %q is %d bytes", in, max, got, len(got))
		}
		if !utf8.ValidString(got) {
			t.Errorf("Limit(%q, %d) = %q is not valid UTF-8", in, max, got)
		}
	}
	if got := pgtext.Limit(in, 4); got != "ab" {
		t.Errorf("Limit(%q, 4) = %q, want %q (the snowman needs bytes 2 to 4)", in, got, "ab")
	}
	if got := pgtext.Limit(in, 5); got != "ab☃" {
		t.Errorf("Limit(%q, 5) = %q, want %q", in, got, "ab☃")
	}
}

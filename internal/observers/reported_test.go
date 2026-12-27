package observers

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestReportedClamp(t *testing.T) {
	cases := []struct {
		name string
		in   string
		max  int
		want string
	}{
		{"short value untouched", "Dayton-1", MaxTextLen, "Dayton-1"},
		{"exactly at the limit", strings.Repeat("a", MaxTextLen), MaxTextLen, strings.Repeat("a", MaxTextLen)},
		{"one over the limit is cut", strings.Repeat("a", MaxTextLen+1), MaxTextLen, strings.Repeat("a", MaxTextLen)},
		{"cut at runes, not bytes", strings.Repeat("é", 200), MaxTextLen, strings.Repeat("é", MaxTextLen)},
		{"control characters dropped", "ab\x00c\nd\te\x7ff", MaxTextLen, "abcdef"},
		{"dropped before counting", "a\x00\x00\x00b", 2, "ab"},
		{"invalid UTF-8 becomes U+FFFD", "a\xffb", MaxTextLen, "a\uFFFDb"},
		{"empty", "", MaxTextLen, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Reported(c.in).clamp(c.max)
			if got != c.want {
				t.Errorf("Reported(%q).clamp(%d) = %q, want %q", c.in, c.max, got, c.want)
			}
			if !utf8.ValidString(got) {
				t.Errorf("result %q is not valid UTF-8", got)
			}
		})
	}
}

func TestReportedLimitsByKind(t *testing.T) {
	long := Reported(strings.Repeat("x", 5000))
	if n := utf8.RuneCountInString(long.ID()); n != MaxIDLen {
		t.Errorf("ID() kept %d runes, want %d", n, MaxIDLen)
	}
	if n := utf8.RuneCountInString(long.IATA()); n != MaxIATALen {
		t.Errorf("IATA() kept %d runes, want %d", n, MaxIATALen)
	}
	if n := utf8.RuneCountInString(long.Text()); n != MaxTextLen {
		t.Errorf("Text() kept %d runes, want %d", n, MaxTextLen)
	}
}

func TestReportedOptionalText(t *testing.T) {
	if got := Reported("\x00\x01").OptionalText(); got != nil {
		t.Errorf("OptionalText of control characters only = %q, want nil", *got)
	}
	if got := Reported("").OptionalText(); got != nil {
		t.Errorf("OptionalText of empty = %q, want nil", *got)
	}
	if got := Reported("915.0,250,10,5").OptionalText(); got == nil || *got != "915.0,250,10,5" {
		t.Errorf("OptionalText = %v, want the value kept", got)
	}
}

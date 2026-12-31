// Package pgtext makes text from outside, such as a node name or an observer's
// status message, acceptable to a Postgres text column. A text column refuses a
// NUL byte and invalid UTF-8, and one such value fails the whole write it is in,
// which loses the packet. An index refuses a value over about 2700 bytes.
package pgtext

import (
	"strings"
	"unicode/utf8"
)

// Clean returns s as a text column can keep it: NUL bytes are removed and each
// invalid UTF-8 sequence becomes U+FFFD. Text that needs neither is returned
// as it is, without a copy.
func Clean(s string) string {
	if strings.IndexByte(s, 0) < 0 && utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "\uFFFD")
}

// CleanAll returns each element cleaned. A nil slice stays nil.
func CleanAll(list []string) []string {
	if list == nil {
		return nil
	}
	out := make([]string, len(list))
	for i, s := range list {
		out[i] = Clean(s)
	}
	return out
}

// Limit returns s cut to at most max bytes without splitting a character. Use it
// on text an index holds, because a btree entry has a size limit.
func Limit(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// MaxIndexed is the longest text that goes into an index column.
const MaxIndexed = 512

package observers

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Observer-supplied strings come straight from the MQTT topic (id, IATA) or the
// status JSON (origin, model, firmware, client version, radio). Any publisher
// controls them, and each new id is a new row in observers, a table most packet
// queries join. They are cleaned and cut to length before they reach the
// database. A value is truncated, not rejected, so an observer with a long name
// still appears.
const (
	MaxIDLen   = 128 // ids are 64-hex pubkeys in practice
	MaxTextLen = 128 // name, model, firmware, client version, radio
	MaxIATALen = 16  // region codes are 3 to 8 characters
)

// Reported is a string an observer supplied, as received.
type Reported string

// ID returns the value as an observer id.
func (r Reported) ID() string { return r.clamp(MaxIDLen) }

// IATA returns the value as a region code.
func (r Reported) IATA() string { return r.clamp(MaxIATALen) }

// Text returns the value as free text such as a name or a firmware string.
func (r Reported) Text() string { return r.clamp(MaxTextLen) }

// OptionalText returns Text, or nil when nothing is left once it is cleaned.
func (r Reported) OptionalText() *string {
	text := r.Text()
	if text == "" {
		return nil
	}
	return &text
}

// clamp drops control characters, which includes the NUL byte that Postgres
// refuses in text, replaces bytes that are not UTF-8 with U+FFFD, and cuts the
// result to max runes.
func (r Reported) clamp(max int) string {
	s := strings.Map(func(c rune) rune {
		if unicode.IsControl(c) {
			return -1
		}
		return c
	}, string(r))
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}

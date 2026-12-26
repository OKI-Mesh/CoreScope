package types

import "strings"

// IATA is an observer's region code as stored: trimmed and upper-case, or
// empty when the observer has none. The database enforces the same rule with
// the observers_iata_normalized CHECK, so a writer that skips NewIATA fails
// loudly instead of storing a code the region filters cannot match.
type IATA string

// NewIATA trims surrounding whitespace and upper-cases the code. Any
// whitespace or case a status message arrived with is normalized here, once,
// at the boundary.
func NewIATA(raw string) IATA {
	return IATA(strings.ToUpper(strings.TrimSpace(raw)))
}

// IsValid reports whether the code is exactly three upper-case ASCII letters,
// the shape of a real IATA airport code. Observers announce a free-text region
// on their MQTT topic, so values such as "REPEATER" reach the database; the
// column CHECK only requires the normalized form, so the shape is checked by
// whoever loads old data.
func (i IATA) IsValid() bool {
	if len(i) != 3 {
		return false
	}
	for _, c := range []byte(i) {
		if c < 'A' || c > 'Z' {
			return false
		}
	}
	return true
}

// IsZero reports whether there is no code.
func (i IATA) IsZero() bool {
	return i == ""
}

func (i IATA) String() string {
	return string(i)
}

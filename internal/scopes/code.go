package scopes

import (
	"encoding/hex"
	"strings"
)

// Code is the two-byte transport code a sender puts on a region-scoped packet.
// On the wire and in the database it is the four hex characters of its bytes,
// low byte first.
type Code uint16

// ParseCode reads a code from its four hex characters. It reports false for
// anything else.
func ParseCode(s string) (Code, bool) {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 2 {
		return 0, false
	}
	return Code(b[0]) | Code(b[1])<<8, true
}

// String is the wire form: upper-case hex, low byte first.
func (c Code) String() string {
	return strings.ToUpper(hex.EncodeToString([]byte{byte(c & 0xFF), byte(c >> 8)}))
}

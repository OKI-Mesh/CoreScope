package types

import (
	"encoding/hex"
	"fmt"
	"strings"
)

type RawFrame []byte

func ParseRawFrame(s string) (RawFrame, error) {
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("raw frame: %w", err)
	}
	if b == nil {
		b = []byte{}
	}
	return RawFrame(b), nil
}

func (f RawFrame) Hex() string {
	return strings.ToUpper(hex.EncodeToString(f))
}

// HashSize is the path hash size in bytes (1 to 3) of a frame sent on route.
// The path byte holds the size minus one in its top two bits; it sits after the
// header byte and, on a transport route, after four transport-code bytes. It
// reports false when the route is unknown, the frame has no path byte, or the
// size is the reserved 4. The transmissions.hash_size column computes the same
// value in SQL.
func (f RawFrame) HashSize(route RouteType) (size int, ok bool) {
	if route == RouteUnknown {
		return 0, false
	}
	offset := 1
	if route.IsTransport() {
		offset = 5
	}
	if len(f) <= offset {
		return 0, false
	}
	size = int(f[offset]>>6) + 1
	if size == 4 {
		return 0, false
	}
	return size, true
}

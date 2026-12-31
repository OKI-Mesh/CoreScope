package decoder

import (
	"encoding/hex"
	"strings"
	"testing"
	"unicode/utf8"
)

// advertNamed decodes an advert whose name field carries exactly the given bytes.
func advertNamed(t *testing.T, name string) string {
	t.Helper()
	pubkey := repeatHex("AA", 32)
	timestamp := "78563412"
	signature := repeatHex("BB", 64)
	flags := "81" // chat(1) | hasName(0x80)
	raw := "1200" + pubkey + timestamp + signature + flags + hex.EncodeToString([]byte(name))
	pkt, err := DecodePacket(raw, nil, false)
	if err != nil {
		t.Fatalf("DecodePacket: %v", err)
	}
	return pkt.Payload.Name
}

func TestDecodeAdvertNameIsNeverCutInsideACharacter(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"a two-byte character straddling byte 32", strings.Repeat("X", 31) + "é", strings.Repeat("X", 31)},
		{"three-byte characters, the last one straddling", strings.Repeat("日", 11), strings.Repeat("日", 10)},
		{"a four-byte character straddling", strings.Repeat("X", 30) + "😀", strings.Repeat("X", 30)},
		{"a name that ends exactly on byte 32", strings.Repeat("日", 10) + "é", strings.Repeat("日", 10) + "é"},
		{"a short name is untouched", "Repeater é", "Repeater é"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := advertNamed(t, tc.in)
			if got != tc.want {
				t.Errorf("name = %q, want %q", got, tc.want)
			}
			if !utf8.ValidString(got) {
				t.Errorf("name %q is not valid UTF-8, so Postgres would refuse the packet", got)
			}
			if len(got) > 32 {
				t.Errorf("name is %d bytes, want at most 32", len(got))
			}
		})
	}
}

func TestDecodeAdvertNameWithInvalidBytesStaysValidAfterTruncation(t *testing.T) {
	// Each invalid byte becomes U+FFFD, which is three bytes, so the cut falls in a
	// different place than on the wire.
	got := advertNamed(t, strings.Repeat("\xff", 20))
	if !utf8.ValidString(got) {
		t.Errorf("name %q is not valid UTF-8", got)
	}
	if len(got) > 32 {
		t.Errorf("name is %d bytes, want at most 32", len(got))
	}
}

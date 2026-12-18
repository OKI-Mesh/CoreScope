package decoder

import (
	"reflect"
	"testing"
)

func TestParseNodeKeys(t *testing.T) {
	cases := []struct {
		name    string
		decoded string
		want    NodeKeys
		wantErr bool
	}{
		{"empty document", "", nil, false},
		{"no key fields", `{"type":"GRP_TXT","channel":"#wardriving"}`, nil, false},
		{"advert", `{"type":"ADVERT","pubKey":"aa01"}`, NodeKeys{"aa01"}, false},
		{"addressed message", `{"type":"TXT_MSG","srcPubKey":"bb02","destPubKey":"cc03"}`, NodeKeys{"cc03", "bb02"}, false},
		{"all three in field order", `{"pubKey":"aa01","destPubKey":"cc03","srcPubKey":"bb02"}`, NodeKeys{"aa01", "cc03", "bb02"}, false},
		{"uppercase and padding are normalised", `{"pubKey":" AA01 "}`, NodeKeys{"aa01"}, false},
		{"the same key twice is one key", `{"pubKey":"aa01","srcPubKey":"AA01"}`, NodeKeys{"aa01"}, false},
		{"empty strings are skipped", `{"pubKey":"","srcPubKey":"bb02"}`, NodeKeys{"bb02"}, false},
		{"a number in a key field is ignored, the others are kept", `{"pubKey":7,"srcPubKey":"bb02"}`, NodeKeys{"bb02"}, false},
		{"null is ignored", `{"pubKey":null,"destPubKey":"cc03"}`, NodeKeys{"cc03"}, false},
		{"an object in a key field is ignored", `{"pubKey":{"x":1},"destPubKey":"cc03"}`, NodeKeys{"cc03"}, false},
		{"key-like text that is not a field", `{"name":"mypubKeyfan"}`, nil, false},
		{"not json", `{"pubKey":`, nil, true},
		{"not an object", `["pubKey"]`, nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := ParseNodeKeys(c.decoded)
			if (err != nil) != c.wantErr {
				t.Fatalf("ParseNodeKeys(%s) error = %v, want error %v", c.decoded, err, c.wantErr)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("ParseNodeKeys(%s) = %v, want %v", c.decoded, got, c.want)
			}
		})
	}
}

func TestNodeKeysContains(t *testing.T) {
	keys := NodeKeys{"aa01", "bb02"}
	if !keys.Contains("bb02") {
		t.Error("Contains(bb02) = false, want true")
	}
	if keys.Contains("cc03") {
		t.Error("Contains(cc03) = true, want false")
	}
	if (NodeKeys)(nil).Contains("aa01") {
		t.Error("nil NodeKeys contains aa01")
	}
}

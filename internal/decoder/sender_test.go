package decoder

import "testing"

func TestPayloadSenderKey(t *testing.T) {
	full := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	cases := []struct {
		name    string
		payload Payload
		want    string
	}{
		{"an advert names its advertiser", Payload{PubKey: full}, full},
		{"a discover response names its responder, not the request's key field", Payload{CtrlSubtype: "DISCOVER_RESP", CtrlPubKey: "abcdef0123456789", PubKey: full}, "abcdef0123456789"},
		{"a discover request has no sender key", Payload{CtrlSubtype: "DISCOVER_REQ"}, ""},
		{"a frame with no key", Payload{}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.payload.SenderKey(); got != c.want {
				t.Errorf("SenderKey() = %q, want %q", got, c.want)
			}
		})
	}
}

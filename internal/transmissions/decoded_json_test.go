package transmissions

import "testing"

func TestInputStoredDecodedJSON(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"plain JSON is untouched", `{"text":"hello","n":1}`, `{"text":"hello","n":1}`},
		{"a NUL escape is removed", `{"text":"a\u0000b"}`, `{"text":"ab"}`},
		{"every NUL escape is removed", `{"a":"\u0000x\u0000","b":"\u0000"}`, `{"a":"x","b":""}`},
		{"an escaped backslash before u0000 is not a NUL escape", `{"text":"\\u0000"}`, `{"text":"\\u0000"}`},
		{"an escaped backslash before a NUL escape keeps the backslash", `{"text":"\\\u0000"}`, `{"text":"\\"}`},
		{"other escapes are untouched", `{"text":"line\nbreak \"q\" é"}`, `{"text":"line\nbreak \"q\" é"}`},
		{"a raw NUL byte is dropped", "{\"text\":\"a\x00b\"}", `{"text":"ab"}`},
		{"invalid UTF-8 becomes U+FFFD", "{\"text\":\"a\xffb\"}", "{\"text\":\"a�b\"}"},
		{"an empty string stays empty", ``, ``},
		{"a trailing backslash does not run off the end", `abc\`, `abc\`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := (Input{DecodedJSON: tc.in}).StoredDecodedJSON(); got != tc.want {
				t.Errorf("StoredDecodedJSON(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

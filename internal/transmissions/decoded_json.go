package transmissions

import "strings"

// nulEscape is how encoding/json writes a NUL character inside a string.
const nulEscape = `\u0000`

// StoredDecodedJSON is DecodedJSON as the database can keep it and the rollups
// can read it.
//
// The rollups cast decoded_json to jsonb, and jsonb cannot hold a NUL, so a
// packet whose text carried a NUL (a channel message, a sender name) would make
// that cast fail. `IS JSON OBJECT` accepts such text, so the failure would come
// from inside the rollup, and every run would stop at that packet's day: the
// watermark would never pass it and retention would never delete beyond it.
// The NUL escapes are therefore removed here, once, where the text enters.
//
// An escaped backslash followed by u0000 is not a NUL escape and stays. A raw NUL
// byte or an invalid UTF-8 sequence, which a text column refuses, is dropped or
// replaced with U+FFFD, as the ETL does for the history it loads.
func (in Input) StoredDecodedJSON() string {
	s := in.DecodedJSON
	if strings.Contains(s, nulEscape) {
		var b strings.Builder
		b.Grow(len(s))
		for i := 0; i < len(s); {
			if s[i] == '\\' && i+1 < len(s) {
				if strings.HasPrefix(s[i:], nulEscape) {
					i += len(nulEscape)
					continue
				}
				b.WriteString(s[i : i+2])
				i += 2
				continue
			}
			b.WriteByte(s[i])
			i++
		}
		s = b.String()
	}
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "�")
}

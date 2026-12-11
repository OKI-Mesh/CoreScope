package scopes

import (
	"crypto/hmac"
	"crypto/sha256"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Key is a region's transport key: the first 16 bytes of SHA-256 over the name
// with its leading "#". Case is significant, because the hash covers the raw
// bytes: "#BEHSS" and "#behss" are different regions.
type Key [16]byte

// KeyFor derives the key of a region. The name may be given with or without its
// leading "#". It does not check that the name is a legal region name; that is
// types.RegionName.Canonical.
func KeyFor(name types.RegionName) Key {
	sum := sha256.Sum256([]byte("#" + name.Key()))
	return Key(sum[:16])
}

// Code is what a sender in this region puts on a packet of the given payload
// type: the first two bytes of an HMAC over the type byte and the payload, low
// byte first. 0x0000 means "no scope" and 0xFFFF is reserved, so a result of
// either is moved to the nearest legal value.
func (k Key) Code(payloadType types.PayloadType, payload []byte) Code {
	mac := hmac.New(sha256.New, k[:])
	mac.Write([]byte{byte(payloadType)})
	mac.Write(payload)
	sum := mac.Sum(nil)
	code := Code(sum[0]) | Code(sum[1])<<8
	switch code {
	case 0:
		return 1
	case 0xFFFF:
		return 0xFFFE
	}
	return code
}

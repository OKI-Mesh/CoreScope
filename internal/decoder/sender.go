package decoder

// SenderKey is the pubkey a frame carries for the node that sent it: the
// advertiser's key in an ADVERT, and the responder's own key in a CONTROL
// DISCOVER_RESP (8 bytes when the request asked for a prefix, else 32). It is ""
// for every other frame, which names its sender by a path hash at most.
func (p Payload) SenderKey() string {
	if p.CtrlSubtype == "DISCOVER_RESP" {
		return p.CtrlPubKey
	}
	return p.PubKey
}

package decoder

import (
	"encoding/json"
	"strings"
)

// NodeKeys are the node public keys one transmission names in its decoded
// JSON: pubKey (the advertising node), destPubKey (the addressed node) and
// srcPubKey (the sending node), in that order. They are lowercase, without
// repeats and never empty. The transmission_nodes table holds one row per key,
// and the ingestor, the ETL and the in-memory store's byNode index all read
// the same three fields.
type NodeKeys []string

// optionalString reads a JSON string and leaves any other JSON value (a
// number, null, an object) as the empty string, so one odd field never hides
// the keys beside it.
type optionalString string

func (s *optionalString) UnmarshalJSON(data []byte) error {
	var value string
	if json.Unmarshal(data, &value) == nil {
		*s = optionalString(value)
	}
	return nil
}

type decodedNodeKeys struct {
	PubKey     optionalString `json:"pubKey"`
	DestPubKey optionalString `json:"destPubKey"`
	SrcPubKey  optionalString `json:"srcPubKey"`
}

// ParseNodeKeys reads the node keys out of a transmission's decoded JSON. An
// empty document, or one that names no key, gives no keys and no error. A
// document that is not a JSON object is an error, and the caller decides how
// loud that is.
func ParseNodeKeys(decodedJSON string) (NodeKeys, error) {
	// Almost every payload that names a key spells it pubKey, destPubKey or
	// srcPubKey, so this skips the JSON parse for the ones that cannot.
	if !strings.Contains(decodedJSON, "ubKey") {
		return nil, nil
	}
	var fields decodedNodeKeys
	if err := json.Unmarshal([]byte(decodedJSON), &fields); err != nil {
		return nil, err
	}
	var keys NodeKeys
	for _, value := range []optionalString{fields.PubKey, fields.DestPubKey, fields.SrcPubKey} {
		key := strings.ToLower(strings.TrimSpace(string(value)))
		if key == "" || keys.Contains(key) {
			continue
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// Contains reports whether key is one of the keys.
func (k NodeKeys) Contains(key string) bool {
	for _, have := range k {
		if have == key {
			return true
		}
	}
	return false
}

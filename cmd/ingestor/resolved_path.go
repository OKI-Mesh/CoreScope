package main

// hopPubkeys is a resolved path in the shape the observation insert takes: the
// full public key of each hop that was named and nil for each that was not.
func hopPubkeys(resolved []string) []*string {
	out := make([]*string, len(resolved))
	for i := range resolved {
		if resolved[i] != "" {
			out[i] = &resolved[i]
		}
	}
	return out
}

// resolvedPubkeys flattens a resolved path to the non-nil pubkeys it
// contains, deduplicating repeats within the same path. Used by the
// relay-aware last_seen touch (#1598); nil entries are unresolved or
// ambiguous hops and are deliberately dropped.
func resolvedPubkeys(rp []*string) []string {
	if len(rp) == 0 {
		return nil
	}
	out := make([]string, 0, len(rp))
	seen := make(map[string]bool, len(rp))
	for _, p := range rp {
		if p == nil || *p == "" || seen[*p] {
			continue
		}
		seen[*p] = true
		out = append(out, *p)
	}
	return out
}

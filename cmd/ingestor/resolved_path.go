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

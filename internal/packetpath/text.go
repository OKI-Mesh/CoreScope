package packetpath

// A stored path is a JSON array of hex hop strings such as ["A433","BB11"].
// Hops carry no escapes, so the scanners below read between the quotes without
// unmarshalling and without allocating: the rules built on them run over every
// observation in the store (2.9M on the reference deployment).

// LastHop returns the last quoted token of a stored path, or "" when there is
// none. It scans backwards, since only the final element is needed.
func LastHop(path string) string {
	end := -1
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] != '"' {
			continue
		}
		if end < 0 {
			end = i
			continue
		}
		return path[i+1 : end]
	}
	return ""
}

// NextHop returns the hop that starts after offset pos of a stored path and the
// offset after it, or ok=false when no hop is left. Start with pos 0.
func NextHop(path string, pos int) (hop string, next int, ok bool) {
	open := indexQuote(path[pos:])
	if open < 0 {
		return "", pos, false
	}
	start := pos + open + 1
	n := indexQuote(path[start:])
	if n < 0 {
		return "", pos, false
	}
	return path[start : start+n], start + n + 1, true
}

func indexQuote(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '"' {
			return i
		}
	}
	return -1
}

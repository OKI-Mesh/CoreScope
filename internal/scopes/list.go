package scopes

import "strings"

// ParseRegionList splits a comma-separated list of region names, as stored in a
// node's regions_csv, dropping blanks. The result is never nil.
func ParseRegionList(csv string) []string {
	names := []string{}
	for _, part := range strings.Split(csv, ",") {
		if part = strings.TrimSpace(part); part != "" {
			names = append(names, part)
		}
	}
	return names
}

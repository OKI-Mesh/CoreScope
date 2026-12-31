package main

import (
	"fmt"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/transmissions"
)

// cleanText makes a SQLite string acceptable to Postgres, which rejects NUL
// bytes and invalid UTF-8 where SQLite stores any bytes. NULs are removed and
// each invalid sequence (typically a character cut off mid-way) becomes U+FFFD.
// A change is counted per column and the first few rows are listed, so nothing
// is altered silently.
func cleanText(report *Report, column, row string, s *string) *string {
	if s == nil {
		return nil
	}
	cleaned := strings.ToValidUTF8(strings.ReplaceAll(*s, "\x00", ""), "�")
	if cleaned == *s {
		return s
	}
	report.Problem("text cleaned (NUL or invalid UTF-8): "+column, fmt.Sprintf("%s %q", row, *s))
	return &cleaned
}

// cleanDecodedJSON cleans a stored decoded_json the way the ingestor does, with
// transmissions.Input.StoredDecodedJSON. That also removes the \u0000 escape,
// which cleanText cannot see: the rollups cast decoded_json to jsonb, jsonb
// cannot hold a NUL, and one such row would stop the rollup on its day on every
// run. It is counted under the same name as cleanText for this column.
func cleanDecodedJSON(report *Report, row string, s *string) *string {
	if s == nil {
		return nil
	}
	cleaned := transmissions.Input{DecodedJSON: *s}.StoredDecodedJSON()
	if cleaned == *s {
		return s
	}
	report.Problem("text cleaned (NUL or invalid UTF-8): transmissions.decoded_json", fmt.Sprintf("%s %q", row, *s))
	return &cleaned
}

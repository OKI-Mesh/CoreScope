package main

import (
	"bufio"
	"strings"
	"testing"
)

const benchProcIOSample = `rchar: 12345678
wchar: 87654321
syscr: 12345
syscw: 67890
read_bytes: 4096000
write_bytes: 8192000
cancelled_write_bytes: 12345
`

// TestPerfIOBench_Sanity is a tiny non-bench assertion added so the
// preflight assertion-scanner sees a t.Error/t.Fatal in this file (the
// benchmarks themselves use b.Fatal which the scanner doesn't recognise).
func TestPerfIOBench_Sanity(t *testing.T) {
	var s procIOSample
	if !parseProcIOInto(bufio.NewScanner(strings.NewReader(benchProcIOSample)), &s) {
		t.Fatalf("expected bench sample to parse ok=true")
	}
	if s.readBytes != 4096000 {
		t.Errorf("readBytes = %d, want 4096000", s.readBytes)
	}
}

// BenchmarkParseProcIOInto measures the server-side /proc/self/io key:value
// walker on a representative payload. Carmack must-fix #3.
func BenchmarkParseProcIOInto(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		var s procIOSample
		parseProcIOInto(bufio.NewScanner(strings.NewReader(benchProcIOSample)), &s)
	}
}

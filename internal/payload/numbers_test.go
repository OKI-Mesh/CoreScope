package payload

import (
	"encoding/json"
	"math"
	"testing"
)

func TestFloat(t *testing.T) {
	tests := []struct {
		name   string
		input  interface{}
		want   float64
		wantOK bool
	}{
		{"float64", float64(3.14), 3.14, true},
		{"float32", float32(2.5), 2.5, true},
		{"int", int(42), 42.0, true},
		{"int64", int64(100), 100.0, true},
		{"json.Number valid", json.Number("9.5"), 9.5, true},
		{"json.Number invalid", json.Number("not_a_number"), 0, false},
		{"string valid", "3.14", 3.14, true},
		{"string with spaces", "  -7.5  ", -7.5, true},
		{"string integer", "42", 42.0, true},
		{"string invalid", "hello", 0, false},
		{"string empty", "", 0, false},
		{"uint", uint(10), 10.0, true},
		{"uint64", uint64(999), 999.0, true},
		{"bool unsupported", true, 0, false},
		{"nil unsupported", nil, 0, false},
		{"slice unsupported", []int{1}, 0, false},
		{"float64 zero", float64(0), 0.0, true},
		{"float64 negative", float64(-5.5), -5.5, true},
		{"int64 large", int64(math.MaxInt32), float64(math.MaxInt32), true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := Float(tt.input)
			if ok != tt.wantOK {
				t.Errorf("Float(%v) ok=%v, want %v", tt.input, ok, tt.wantOK)
			}
			if ok && got != tt.want {
				t.Errorf("Float(%v) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

func TestStripUnitSuffix(t *testing.T) {
	tests := []struct {
		input, want string
	}{
		{"-110dBm", "-110"},
		{"-110DBM", "-110"},
		{"5.5dB", "5.5"},
		{"100mW", "100"},
		{"1.5km", "1.5"},
		{"500m", "500"},
		{"10mi", "10"},
		{"42", "42"},
		{"", ""},
		{"hello", "hello"},
	}
	for _, tt := range tests {
		got := stripUnitSuffix(tt.input)
		if got != tt.want {
			t.Errorf("stripUnitSuffix(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}

func TestFloatWithUnits(t *testing.T) {
	tests := []struct {
		input interface{}
		want  float64
		ok    bool
	}{
		{"-110dBm", -110.0, true},
		{"5.5dB", 5.5, true},
		{"100mW", 100.0, true},
		{"-85.3dBm", -85.3, true},
		{"42", 42.0, true},
		{"not_a_number", 0, false},
	}
	for _, tt := range tests {
		got, ok := Float(tt.input)
		if ok != tt.ok {
			t.Errorf("Float(%v) ok=%v, want %v", tt.input, ok, tt.ok)
		}
		if ok && got != tt.want {
			t.Errorf("Float(%v) = %v, want %v", tt.input, got, tt.want)
		}
	}
}

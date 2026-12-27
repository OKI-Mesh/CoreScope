package observers

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestMetaFromStatusCapsTextFields(t *testing.T) {
	long := strings.Repeat("x", 5000)
	meta := MetaFromStatus(map[string]interface{}{
		"model":          long,
		"firmware":       long,
		"client_version": long,
		"radio":          long + "\x00",
	})
	if meta == nil {
		t.Fatal("no metadata")
	}
	for name, got := range map[string]*string{
		"model": meta.Model, "firmware": meta.Firmware, "client_version": meta.ClientVersion, "radio": meta.Radio,
	} {
		if got == nil {
			t.Errorf("%s: no value stored", name)
			continue
		}
		if n := utf8.RuneCountInString(*got); n != MaxTextLen {
			t.Errorf("%s: %d runes stored, want %d", name, n, MaxTextLen)
		}
	}
}

func TestMetaFromStatusIgnoresATextFieldThatIsOnlyControlCharacters(t *testing.T) {
	meta := MetaFromStatus(map[string]interface{}{"model": "\x00\x01", "radio": "915.0,250,10,5"})
	if meta == nil {
		t.Fatal("no metadata")
	}
	if meta.Model != nil {
		t.Errorf("model = %q, want none", *meta.Model)
	}
	if meta.Radio == nil || *meta.Radio != "915.0,250,10,5" {
		t.Errorf("radio = %v, want it kept", meta.Radio)
	}
}

func TestMetaFromStatusTreatsANoiseFloorOfZeroAsNoReading(t *testing.T) {
	floor := func(v float64) *float64 { return &v }
	cases := []struct {
		name string
		msg  map[string]interface{}
		want *float64
	}{
		{"zero at the top level", map[string]interface{}{"noise_floor": 0.0, "battery_mv": 4100.0}, nil},
		{"zero in the stats object", map[string]interface{}{"stats": map[string]interface{}{"noise_floor": 0.0, "battery_mv": 4100.0}}, nil},
		{"a real floor is kept", map[string]interface{}{"noise_floor": -112.0}, floor(-112)},
		{"a fractional floor is kept", map[string]interface{}{"stats": map[string]interface{}{"noise_floor": -108.5}}, floor(-108.5)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			meta := MetaFromStatus(c.msg)
			if meta == nil {
				t.Fatal("no metadata")
			}
			switch {
			case c.want == nil && meta.NoiseFloor != nil:
				t.Errorf("noise floor = %v, want none", *meta.NoiseFloor)
			case c.want != nil && (meta.NoiseFloor == nil || *meta.NoiseFloor != *c.want):
				t.Errorf("noise floor = %v, want %v", meta.NoiseFloor, *c.want)
			}
		})
	}
}

func TestMetaFromStatusReadsStatsFromTheStatsObjectBeforeTheTopLevel(t *testing.T) {
	meta := MetaFromStatus(map[string]interface{}{
		"battery_mv": 3000.0,
		"stats":      map[string]interface{}{"battery_mv": 4100.4},
	})
	if meta == nil || meta.BatteryMv == nil || *meta.BatteryMv != 4100 {
		t.Fatalf("battery = %v, want 4100 from the stats object, rounded", meta)
	}
}

func TestMetaFromStatusReturnsNilWhenThereIsNothingToStore(t *testing.T) {
	if meta := MetaFromStatus(map[string]interface{}{"origin": "Dayton-1", "noise_floor": 0.0}); meta != nil {
		t.Errorf("metadata = %+v, want none", meta)
	}
}

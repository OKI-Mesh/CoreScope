package lora

import "testing"

func dbm(v float64) *float64 { return &v }

func same(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func TestSignalMeasured(t *testing.T) {
	cases := []struct {
		name        string
		snr, rssi   *float64
		wantSNR     *float64
		wantRSSI    *float64
		wantWrapped bool
		wantNoRSSI  bool
		wantNoSNR   bool
	}{
		{"plain reception", dbm(5.5), dbm(-90), dbm(5.5), dbm(-90), false, false, false},
		{"wrapped 119 is -137 dBm", dbm(-12), dbm(119), dbm(-12), dbm(-137), true, false, false},
		{"wrapped 127 is -129 dBm", dbm(-12), dbm(127), dbm(-12), dbm(-129), true, false, false},
		{"-128 is a real reading", dbm(-12), dbm(-128), dbm(-12), dbm(-128), false, false, false},
		{"128 is left as reported", dbm(1), dbm(128), dbm(1), dbm(128), false, false, false},
		{"200 is left as reported", dbm(1), dbm(200), dbm(1), dbm(200), false, false, false},
		{"empty pair", dbm(0), dbm(0), nil, nil, false, true, true},
		{"RSSI 0 with a real SNR keeps the SNR", dbm(3.25), dbm(0), dbm(3.25), nil, false, true, false},
		{"SNR 0 with a real RSSI is a measurement", dbm(0), dbm(-95), dbm(0), dbm(-95), false, false, false},
		{"SNR 0 with no RSSI is a measurement", dbm(0), nil, dbm(0), nil, false, false, false},
		{"no SNR, wrapped RSSI", nil, dbm(120), nil, dbm(-136), true, false, false},
		{"nothing reported", nil, nil, nil, nil, false, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := Signal{SNR: c.snr, RSSI: c.rssi}
			got := in.Measured()
			if !same(got.SNR, c.wantSNR) || !same(got.RSSI, c.wantRSSI) {
				t.Errorf("Measured() = snr %v rssi %v, want snr %v rssi %v", got.SNR, got.RSSI, c.wantSNR, c.wantRSSI)
			}
			if in.HasWrappedRSSI() != c.wantWrapped || in.HasNoRSSIReading() != c.wantNoRSSI || in.HasNoSNRReading() != c.wantNoSNR {
				t.Errorf("wrapped %v, no RSSI %v, no SNR %v; want %v, %v, %v",
					in.HasWrappedRSSI(), in.HasNoRSSIReading(), in.HasNoSNRReading(), c.wantWrapped, c.wantNoRSSI, c.wantNoSNR)
			}
		})
	}
}

func TestSignalMeasuredDoesNotChangeTheReceiver(t *testing.T) {
	snr, rssi := dbm(0), dbm(119)
	in := Signal{SNR: snr, RSSI: rssi}
	in.Measured()
	if *snr != 0 || *rssi != 119 || in.SNR != snr || in.RSSI != rssi {
		t.Errorf("Measured changed its input: snr %v rssi %v", *snr, *rssi)
	}
}

func TestNoiseFloorMeasured(t *testing.T) {
	for floor, want := range map[NoiseFloor]bool{0: false, -112: true, -108.5: true, -120: true} {
		if got := floor.Measured(); got != want {
			t.Errorf("NoiseFloor(%v).Measured() = %v, want %v", floor, got, want)
		}
	}
}

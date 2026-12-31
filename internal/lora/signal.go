package lora

// Signal is the SNR and RSSI an observer reported for one reception. A nil field
// was not sent.
//
// Companion radios send RSSI as a signed byte (firmware examples/companion_radio/
// MyMesh.cpp, logRxRaw: (int8_t)(rssi)), so a reception below -128 dBm arrives as
// 1 to 127: -137 dBm becomes 119. A LoRa reception is never above 0 dBm, so a
// positive RSSI is that byte, and subtracting 256 gives the dBm back.
//
// RSSI 0 is no reading: the observer sent none, and radios without an RSSI return
// 0. An SNR of 0 next to it is the same empty pair, not a measured 0 dB.
type Signal struct {
	SNR  *float64
	RSSI *float64
}

// HasWrappedRSSI reports whether the RSSI is the signed byte of a reception
// below -128 dBm.
func (s Signal) HasWrappedRSSI() bool {
	return s.RSSI != nil && *s.RSSI > 0 && *s.RSSI <= 127
}

// HasNoRSSIReading reports whether the observer sent an RSSI of 0.
func (s Signal) HasNoRSSIReading() bool {
	return s.RSSI != nil && *s.RSSI == 0
}

// HasNoSNRReading reports whether the SNR is the 0 of an empty pair: an SNR of 0
// reported next to an RSSI of 0. An SNR of 0 next to a real RSSI is a
// measurement.
func (s Signal) HasNoSNRReading() bool {
	return s.SNR != nil && *s.SNR == 0 && s.HasNoRSSIReading()
}

// Measured returns what the radio measured. A wrapped RSSI becomes its dBm, and a
// value that is no reading becomes nil. The receiver is not changed.
func (s Signal) Measured() Signal {
	out := s
	if s.HasNoSNRReading() {
		out.SNR = nil
	}
	switch {
	case s.HasNoRSSIReading():
		out.RSSI = nil
	case s.HasWrappedRSSI():
		dbm := *s.RSSI - 256
		out.RSSI = &dbm
	}
	return out
}

// NoiseFloor is the noise floor an observer reported, in dBm.
//
// The firmware sets it to 0 until its first calibration (RadioLibWrappers.cpp
// sets _noise_floor = 0 on begin and reset), so a status sent after a restart
// reports 0. A real floor of exactly 0 dBm is not possible on these radios: the
// firmware averages RSSI samples below the current floor and clamps at -120.
type NoiseFloor float64

// Measured reports whether the observer had measured its noise floor.
func (n NoiseFloor) Measured() bool {
	return n != 0
}

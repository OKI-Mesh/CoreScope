package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

func TestMetricsSamplesMarksRebootsOnTheWireAndListsThem(t *testing.T) {
	tx := func(v int64) *int64 { return &v }
	at := func(minute int) time.Time { return time.Date(2026, time.April, 5, 0, minute, 0, 0, time.UTC) }

	samples, reboots := metricsSamples([]observers.Metric{
		{Timestamp: at(0), TxAirSecs: tx(1000)},
		{Timestamp: at(5), TxAirSecs: tx(10)}, // a counter went down
		{Timestamp: at(10), TxAirSecs: tx(25)},
	}, 300)

	if len(samples) != 3 {
		t.Fatalf("samples = %d, want 3", len(samples))
	}
	if len(reboots) != 1 || !reboots[0].Time.Equal(at(5)) {
		t.Fatalf("reboots = %v, want the second sample's timestamp", reboots)
	}
	if samples[1].IsRebootSample == nil || !*samples[1].IsRebootSample {
		t.Error("the reboot sample must carry is_reboot_sample")
	}
	if samples[0].IsRebootSample != nil || samples[2].IsRebootSample != nil {
		t.Error("only the reboot sample carries is_reboot_sample")
	}
	if samples[2].TxAirtimePct == nil || *samples[2].TxAirtimePct != 5.0 {
		t.Errorf("the sample after the reboot is measured from the new baseline: %v", samples[2].TxAirtimePct)
	}
}

func TestMetricsSamplesOfNothingIsNil(t *testing.T) {
	samples, reboots := metricsSamples(nil, 300)
	if samples != nil || reboots != nil {
		t.Errorf("samples=%v reboots=%v, want nil for no input", samples, reboots)
	}
}

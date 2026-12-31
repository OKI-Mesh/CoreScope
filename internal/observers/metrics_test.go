package observers

import (
	"testing"
	"time"
)

func TestParseResolution(t *testing.T) {
	for in, want := range map[string]Resolution{
		"": Raw, "5m": Raw,
		"1h": Hourly, "1d": Daily,
	} {
		got, err := ParseResolution(in)
		if err != nil || got != want {
			t.Errorf("%q: want %q, got %q (%v)", in, want, got, err)
		}
	}
	for _, in := range []string{"raw", "1H", "hourly", "15m", "1d "} {
		_, err := ParseResolution(in)
		if err == nil {
			t.Errorf("%q: want an error", in)
		} else if want := "invalid resolution: " + in + ". Must be 5m, 1h, or 1d"; err.Error() != want {
			t.Errorf("%q: want message %q, got %q", in, want, err.Error())
		}
	}
}

func TestBucketSeconds(t *testing.T) {
	for _, c := range []struct {
		name       string
		resolution Resolution
		interval   int
		want       int
	}{
		{"hourly ignores the configured interval", Hourly, 60, 3600},
		{"daily ignores the configured interval", Daily, 60, 86400},
		{"raw uses the configured interval", Raw, 120, 120},
		{"raw without an interval is five minutes", Raw, 0, 300},
		{"raw with a negative interval is five minutes", Raw, -1, 300},
	} {
		if got := c.resolution.BucketSeconds(c.interval); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

func TestDeltas(t *testing.T) {
	int64Ptr := func(v int64) *int64 { return &v }
	floatPtr := func(v float64) *float64 { return &v }
	at := func(minute int) time.Time {
		return time.Date(2026, time.April, 5, 0, minute, 0, 0, time.UTC)
	}

	t.Run("empty input", func(t *testing.T) {
		if got := Deltas(nil, 300); got != nil {
			t.Errorf("expected nil, got %v", got)
		}
	})

	t.Run("normal delta computation", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(0), NoiseFloor: floatPtr(-112), TxAirSecs: int64Ptr(100), RxAirSecs: int64Ptr(500), RecvErrors: int64Ptr(3), PacketsRecv: int64Ptr(1000)},
			{Timestamp: at(5), NoiseFloor: floatPtr(-110), TxAirSecs: int64Ptr(115), RxAirSecs: int64Ptr(525), RecvErrors: int64Ptr(5), PacketsRecv: int64Ptr(1100)},
		}
		got := Deltas(raw, 300)
		if len(got) != 2 {
			t.Fatalf("expected 2 results, got %d", len(got))
		}
		if got[0].TxAirtimePct != nil || got[0].Reboot {
			t.Errorf("first sample has no deltas: %+v", got[0])
		}
		if got[1].TxAirtimePct == nil || *got[1].TxAirtimePct != 5.0 { // 15 secs / 300 secs
			t.Errorf("tx_airtime_pct = %v, want 5.0", got[1].TxAirtimePct)
		}
		if got[1].RxAirtimePct == nil || *got[1].RxAirtimePct < 8.3 || *got[1].RxAirtimePct > 8.4 { // 25 / 300
			t.Errorf("rx_airtime_pct = %v, want ~8.33", got[1].RxAirtimePct)
		}
		if got[1].RecvErrorRate == nil || *got[1].RecvErrorRate < 1.9 || *got[1].RecvErrorRate > 2.0 { // 2 / (100 + 2)
			t.Errorf("recv_error_rate = %v, want ~1.96", got[1].RecvErrorRate)
		}
	})

	t.Run("reboot detection", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(0), TxAirSecs: int64Ptr(1000), RxAirSecs: int64Ptr(5000)},
			{Timestamp: at(5), TxAirSecs: int64Ptr(10), RxAirSecs: int64Ptr(20)}, // reboot
			{Timestamp: at(10), TxAirSecs: int64Ptr(25), RxAirSecs: int64Ptr(45)},
		}
		got := Deltas(raw, 300)
		if !got[1].Reboot || got[1].TxAirtimePct != nil {
			t.Errorf("second sample = %+v, want a reboot with no deltas", got[1])
		}
		if got[0].Reboot || got[2].Reboot {
			t.Errorf("only the second sample is a reboot: %+v", got)
		}
		// The third sample is measured from the post-reboot baseline.
		if got[2].TxAirtimePct == nil || *got[2].TxAirtimePct != 5.0 { // 15 / 300
			t.Errorf("third sample tx_airtime_pct = %v, want 5.0", got[2].TxAirtimePct)
		}
	})

	t.Run("gap detection", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(0), TxAirSecs: int64Ptr(100)},
			{Timestamp: at(15), TxAirSecs: int64Ptr(200)}, // 15 min gap, more than 2 * 300 s
		}
		if got := Deltas(raw, 300); got[1].TxAirtimePct != nil {
			t.Error("a sample after a gap has no deltas")
		}
	})

	t.Run("a larger bucket widens the gap", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(0), TxAirSecs: int64Ptr(100)},
			{Timestamp: at(15), TxAirSecs: int64Ptr(190)},
		}
		got := Deltas(raw, 3600)
		if got[1].TxAirtimePct == nil || *got[1].TxAirtimePct != 10.0 { // 90 secs / 900 secs
			t.Errorf("tx_airtime_pct = %v, want 10.0", got[1].TxAirtimePct)
		}
	})

	t.Run("a repeated or backwards timestamp has no deltas", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(5), TxAirSecs: int64Ptr(100)},
			{Timestamp: at(5), TxAirSecs: int64Ptr(110)},
		}
		if got := Deltas(raw, 300); got[1].TxAirtimePct != nil {
			t.Error("a zero interval has no deltas")
		}
	})

	t.Run("airtime is clamped to a percentage", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(0), TxAirSecs: int64Ptr(0)},
			{Timestamp: at(5), TxAirSecs: int64Ptr(1000)}, // more seconds than the interval has
		}
		if got := Deltas(raw, 300); got[1].TxAirtimePct == nil || *got[1].TxAirtimePct != 100 {
			t.Errorf("tx_airtime_pct = %v, want 100", got[1].TxAirtimePct)
		}
	})

	t.Run("no packets and no errors has no error rate", func(t *testing.T) {
		raw := []Metric{
			{Timestamp: at(0), RecvErrors: int64Ptr(5), PacketsRecv: int64Ptr(100)},
			{Timestamp: at(5), RecvErrors: int64Ptr(5), PacketsRecv: int64Ptr(100)},
		}
		if got := Deltas(raw, 300); got[1].RecvErrorRate != nil {
			t.Errorf("recv_error_rate = %v, want nil", *got[1].RecvErrorRate)
		}
	})
}

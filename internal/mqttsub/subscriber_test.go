package mqttsub

import (
	"testing"
	"time"
)

func TestSubackRefusal(t *testing.T) {
	cases := []struct {
		name   string
		result map[string]byte
		refuse bool
	}{
		{"granted at QoS 0", map[string]byte{"meshcore/#": 0x00}, false},
		{"granted at QoS 1", map[string]byte{"meshcore/#": 0x01}, false},
		{"granted at QoS 2", map[string]byte{"meshcore/#": 0x02}, false},
		{"refused", map[string]byte{"meshcore/#": 0x80}, true},
		{"refused with a later failure code", map[string]byte{"meshcore/#": 0x8f}, true},
		{"one of two refused", map[string]byte{"a/#": 0x00, "b/#": 0x80}, true},
		{"no return code", map[string]byte{}, true},
		{"no result at all", nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := refusal(c.result); (err != nil) != c.refuse {
				t.Errorf("refusal(%v) = %v, want refusal %v", c.result, err, c.refuse)
			}
		})
	}
}

func TestNextSubscribeDelayDoublesUpToTheCap(t *testing.T) {
	delay := retryInitial
	var got []time.Duration
	for i := 0; i < 8; i++ {
		got = append(got, delay)
		delay = nextDelay(delay)
	}
	want := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
		32 * time.Second, 60 * time.Second, 60 * time.Second, 60 * time.Second}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delays = %v, want %v", got, want)
		}
	}
}

func TestStopWithoutAStartAndTwice(t *testing.T) {
	var subs Subscriber
	subs.Stop()
	subs.Stop()
	if subs.cancel != nil {
		t.Error("stop left a cancel function behind")
	}
}

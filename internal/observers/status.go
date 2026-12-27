package observers

import (
	"math"
	"strings"

	"github.com/OKI-Mesh/CoreScope/internal/lora"
	"github.com/OKI-Mesh/CoreScope/internal/payload"
)

// MetaFromStatus extracts hardware metadata from an MQTT status message.
// Casts battery_mv and uptime_secs to integers (they're always whole numbers).
func MetaFromStatus(msg map[string]interface{}) *Meta {
	meta := &Meta{}
	hasData := false

	if v := text(msg, "model"); v != nil {
		meta.Model = v
		hasData = true
	}
	if v := text(msg, "firmware"); v != nil {
		meta.Firmware = v
		hasData = true
	}
	if v := text(msg, "firmware_version"); v != nil {
		meta.Firmware = v
		hasData = true
	}
	if v := text(msg, "client_version"); v != nil {
		meta.ClientVersion = v
		hasData = true
	}
	if v := text(msg, "clientVersion"); v != nil {
		meta.ClientVersion = v
		hasData = true
	}
	if v := text(msg, "radio"); v != nil {
		meta.Radio = v
		hasData = true
	}

	// Stats fields may be nested under a "stats" object or at top level.
	// Try nested first, fall back to top-level for backward compatibility.
	stats, _ := msg["stats"].(map[string]interface{})

	if v := nestedOrTopLevel(stats, msg, "battery_mv"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int(math.Round(f))
			meta.BatteryMv = &iv
			hasData = true
		}
	}
	if v := nestedOrTopLevel(stats, msg, "uptime_secs"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int64(math.Round(f))
			meta.UptimeSecs = &iv
			hasData = true
		}
	}
	// 0 is the firmware's noise floor before its first calibration, not a
	// reading: it is stored as no value, and the observer keeps the last floor it
	// reported.
	if v := nestedOrTopLevel(stats, msg, "noise_floor"); v != nil {
		if f, ok := payload.Float(v); ok && lora.NoiseFloor(f).Measured() {
			meta.NoiseFloor = &f
			hasData = true
		}
	}
	if v := nestedOrTopLevel(stats, msg, "tx_air_secs"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int(math.Round(f))
			meta.TxAirSecs = &iv
			hasData = true
		}
	}
	if v := nestedOrTopLevel(stats, msg, "rx_air_secs"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int(math.Round(f))
			meta.RxAirSecs = &iv
			hasData = true
		}
	}
	if v := nestedOrTopLevel(stats, msg, "recv_errors"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int(math.Round(f))
			meta.RecvErrors = &iv
			hasData = true
		}
	}
	if v := nestedOrTopLevel(stats, msg, "packets_sent"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int(math.Round(f))
			meta.PacketsSent = &iv
			hasData = true
		}
	}
	if v := nestedOrTopLevel(stats, msg, "packets_recv"); v != nil {
		if f, ok := payload.Float(v); ok {
			iv := int(math.Round(f))
			meta.PacketsRecv = &iv
			hasData = true
		}
	}

	// Issue #1290: firmware 1.16 publishes a `repeat` flag at the top
	// level of the /status JSON (MQTTMessageBuilder.cpp:58 — see
	// agessaman/MeshCore mqtt-bridge-implementation-flex). Accept
	// either a boolean or a case-insensitive `on|off|true|false|1|0`
	// string. Missing field → leave CanRelay nil; the writer preserves
	// the prior column value (default 1, back-compat).
	if v, ok := msg["repeat"]; ok && v != nil {
		switch t := v.(type) {
		case bool:
			b := t
			meta.CanRelay = &b
			hasData = true
		case string:
			s := strings.ToLower(strings.TrimSpace(t))
			switch s {
			case "on", "true", "1", "yes":
				b := true
				meta.CanRelay = &b
				hasData = true
			case "off", "false", "0", "no":
				b := false
				meta.CanRelay = &b
				hasData = true
			}
		case float64:
			b := t != 0
			meta.CanRelay = &b
			hasData = true
		}
	}

	if !hasData {
		return nil
	}
	return meta
}

// nestedOrTopLevel looks up a key in the nested map first, then the top-level map.
func nestedOrTopLevel(nested, toplevel map[string]interface{}, key string) interface{} {
	if nested != nil {
		if v, ok := nested[key]; ok {
			return v
		}
	}
	if v, ok := toplevel[key]; ok {
		return v
	}
	return nil
}

// text returns msg[key] as cleaned observer text, or nil when the key is absent,
// not a string, or empty once cleaned.
func text(msg map[string]interface{}, key string) *string {
	v, ok := msg[key].(string)
	if !ok {
		return nil
	}
	return Reported(v).OptionalText()
}

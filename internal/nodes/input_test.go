package nodes

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func TestInputAdvertNormalisesTheKeyAndCarriesTelemetry(t *testing.T) {
	battery := 3900
	temp := 21.5
	lat, lon := 51.05, 3.72
	reported := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	got := Input{
		PublicKey: "  AABBCC ", Name: "Alice", Role: types.RoleRepeater,
		Lat: &lat, Lon: &lon, BatteryMv: &battery, TemperatureC: &temp,
	}.Advert(reported)

	if got.PublicKey != "aabbcc" || got.Name != "Alice" || !got.ReportedAt.Equal(reported) {
		t.Errorf("advert = %+v", got)
	}
	if got.Position == nil || got.Position.Lat != lat || got.Position.Lon != lon {
		t.Errorf("position = %+v", got.Position)
	}
	if got.Telemetry.BatteryMv == nil || *got.Telemetry.BatteryMv != battery || got.Telemetry.TemperatureC == nil || *got.Telemetry.TemperatureC != temp {
		t.Errorf("telemetry = %+v", got.Telemetry)
	}
}

func TestInputAdvertWithoutAPositionHasNone(t *testing.T) {
	if got := (Input{PublicKey: "aa", Name: "x"}).Advert(time.Now()); got.Position != nil {
		t.Errorf("position = %+v, want nil", got.Position)
	}
}

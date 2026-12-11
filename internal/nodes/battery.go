package nodes

import (
	"time"
)

// BatterySample is a single (timestamp, battery_mv) point.
type BatterySample struct {
	Timestamp time.Time // UTC
	BatteryMv int
}

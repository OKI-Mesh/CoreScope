package scopes

import (
	"time"
)

type Summary struct {
	TransportTotal int64
	Scoped         int64 // transport transmissions with a scope name, including UnknownScope
	Unscoped       int64 // includes every non-transport transmission (#1838)
	UnknownScope   int64 // scoped, but the name did not match a known region
}

type RegionCount struct {
	Name  string
	Count int64
}

type TimePoint struct {
	T        time.Time // bucket start, UTC
	Scoped   int64
	Unscoped int64
}

type AdvertRoleCount struct {
	Role         string
	Unscoped     int64
	UnknownScope int64
	Named        int64
}

type Stats struct {
	Summary       Summary
	ByRegion      []RegionCount
	TimeSeries    []TimePoint
	AdvertsByRole []AdvertRoleCount
}

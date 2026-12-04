package channel

import (
	"time"
)

type Message struct {
	TransmissionID int64
	Hash           string
	DecodedJSON    string
	FirstSeen      time.Time
	ScopeName      *string
	LatestSeen     time.Time
	Repeats        int
	SNR            *float64
	ObserverPubkey *string
	ObserverName   *string
	HopCount       int
}

type Summary struct {
	ChannelHash  string
	MessageCount int
	LastActivity time.Time
	SampleJSON   *string // decoded_json of the newest message in scope
}

type EncryptedSummary struct {
	ChannelHash  string // e.g. "enc_3A"
	MessageCount int
	LastActivity time.Time
}

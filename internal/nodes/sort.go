package nodes

type Sort string

const (
	SortLastSeen    Sort = "lastSeen" // default
	SortName        Sort = "name"
	SortPacketCount Sort = "packetCount"
)

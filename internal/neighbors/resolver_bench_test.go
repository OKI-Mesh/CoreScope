package neighbors_test

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// fleet is a network of repeaters with random keys, most of them placed, the
// shape the resolver sees in production: a one-byte hop names about a dozen
// nodes, a two-byte hop almost always one.
type fleet struct {
	list      []nodes.Node
	directory *neighbors.Directory
	graph     *neighbors.Graph
	// path is a chain of nodes, each linked to the one before it.
	path []string
}

func newFleet(size int) fleet {
	rng := rand.New(rand.NewSource(1))
	role := types.RoleRepeater
	list := make([]nodes.Node, size)
	for i := range list {
		n := nodes.Node{PublicKey: fmt.Sprintf("%016x%016x%016x%016x", rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()), Role: &role, AdvertCount: 1 + rng.Intn(500)}
		if rng.Intn(10) != 0 {
			lat, lon := 39.0+rng.Float64(), -84.5+rng.Float64()
			n.Lat, n.Lon = &lat, &lon
		}
		list[i] = n
	}
	directory := neighbors.NewDirectory(list, nil)

	day := now.Truncate(24 * time.Hour)
	var links []neighbors.Link
	for i := 1; i < size; i++ {
		// Each node hears two earlier ones, so every node has neighbors.
		for _, j := range []int{i - 1, rng.Intn(i)} {
			links = append(links, neighbors.Link{
				Day: day, Kind: neighbors.FirstHop, Sender: list[j].PublicKey, Receiver: list[i].PublicKey,
				Transmissions: int64(1 + rng.Intn(50)), Observations: int64(1 + rng.Intn(100)), FirstSeen: now, LastSeen: now,
			})
		}
	}
	// A share of the links name their far end by a one-byte prefix only.
	for i := 0; i < size/2; i++ {
		sender := list[rng.Intn(size)]
		hop := list[rng.Intn(size)].PublicKey[:2]
		links = append(links, neighbors.Link{
			Day: day, Kind: neighbors.FirstHop, Sender: sender.PublicKey, ReceiverPrefix: hop,
			ReceiverCandidates: directory.Candidates(hop),
			Transmissions:      int64(1 + rng.Intn(20)), Observations: int64(1 + rng.Intn(40)), FirstSeen: now, LastSeen: now,
		})
	}
	path := make([]string, 6)
	for i := range path {
		path[i] = list[i].PublicKey
	}
	return fleet{list: list, directory: directory, graph: neighbors.NewGraph(links, directory, now, neighbors.Options{}), path: path}
}

func BenchmarkDirectoryCandidates(b *testing.B) {
	f := newFleet(3000)
	for _, bytes := range []int{1, 2, 3} {
		hops := make([]string, len(f.list))
		for i, n := range f.list {
			hops[i] = n.PublicKey[:2*bytes]
		}
		b.Run(fmt.Sprintf("%d-byte hop", bytes), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = f.directory.Candidates(hops[i%len(hops)])
			}
		})
	}
}

func BenchmarkResolve(b *testing.B) {
	f := newFleet(3000)
	oneByte := make([]string, len(f.list))
	for i, n := range f.list {
		oneByte[i] = n.PublicKey[:2]
	}
	context := []string{f.list[0].PublicKey}

	b.Run("one-byte hop, no graph, every tier", func(b *testing.B) {
		resolver := neighbors.NewResolver(f.directory, nil)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = resolver.Resolve(oneByte[i%len(oneByte)], context, neighbors.AllTiers, now)
		}
	})
	b.Run("one-byte hop, graph, every tier", func(b *testing.B) {
		resolver := neighbors.NewResolver(f.directory, f.graph)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = resolver.Resolve(oneByte[i%len(oneByte)], context, neighbors.AllTiers, now)
		}
	})
	b.Run("one-byte hop, graph, affinity only", func(b *testing.B) {
		resolver := neighbors.NewResolver(f.directory, f.graph)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = resolver.Resolve(oneByte[i%len(oneByte)], context, neighbors.AffinityOnly, now)
		}
	})
}

func BenchmarkPath(b *testing.B) {
	f := newFleet(3000)
	hops := make([]string, len(f.path))
	for i, pk := range f.path {
		hops[i] = pk[:2]
	}
	resolver := neighbors.NewResolver(f.directory, f.graph)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = resolver.Path(hops, f.path[0], neighbors.AllTiers, now)
	}
}

func BenchmarkNewGraph(b *testing.B) {
	for _, size := range []int{500, 3000} {
		b.Run(fmt.Sprintf("%d nodes", size), func(b *testing.B) {
			rng := rand.New(rand.NewSource(1))
			role := types.RoleRepeater
			list := make([]nodes.Node, size)
			for i := range list {
				list[i] = nodes.Node{PublicKey: fmt.Sprintf("%016x%016x%016x%016x", rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()), Role: &role, AdvertCount: 1}
			}
			directory := neighbors.NewDirectory(list, nil)
			day := now.Truncate(24 * time.Hour)
			var links []neighbors.Link
			for i := 1; i < size; i++ {
				links = append(links, neighbors.Link{
					Day: day, Kind: neighbors.FirstHop, Sender: list[rng.Intn(i)].PublicKey, Receiver: list[i].PublicKey,
					Transmissions: 5, Observations: 10, FirstSeen: now, LastSeen: now,
				})
				hop := list[rng.Intn(size)].PublicKey[:2]
				links = append(links, neighbors.Link{
					Day: day, Kind: neighbors.FirstHop, Sender: list[rng.Intn(size)].PublicKey, ReceiverPrefix: hop,
					ReceiverCandidates: directory.Candidates(hop), Transmissions: 3, Observations: 6, FirstSeen: now, LastSeen: now,
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = neighbors.NewGraph(links, directory, now, neighbors.Options{})
			}
		})
	}
}

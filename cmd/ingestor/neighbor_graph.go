package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/neighbors"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/OKI-Mesh/CoreScope/internal/packetpath"
)

// ResolverRefreshInterval is how often the ingestor reloads the nodes and the
// stored neighbor links its resolver works from. The analytics service rebuilds
// the links every jobs.neighborInterval (15 minutes by default), so a refresh
// finds new links only once per rebuild; it also picks up nodes the ingestor has
// added since, which is why it runs more often than the rebuild.
const ResolverRefreshInterval = 60 * time.Second

// emptyResolver names no hop that is not already unique among no nodes, which is
// to say none. It is what a store resolves with until its first refresh.
var emptyResolver = neighbors.NewResolver(neighbors.NewDirectory(nil, nil), nil)

// SetNeighborSettings sets the window and the geo filter of the graph the
// resolver is built from, and the path-trust threshold the graph applies to a
// hop's evidence. Call it before the first RefreshResolver.
func (s *Store) SetNeighborSettings(settings *neighbors.Settings, trust *packetpath.TrustConfig) {
	s.neighborSettings = settings
	s.pathTrust = trust
}

// pathResolver is the resolver of the latest refresh.
func (s *Store) pathResolver() *neighbors.Resolver {
	if r := s.resolver.Load(); r != nil {
		return r
	}
	return emptyResolver
}

// SetActiveWindow sets how recently a node must have been heard to be a
// candidate when the resolver names a hop. Zero, the default, makes every node a
// candidate. Call it before the first RefreshResolver.
func (s *Store) SetActiveWindow(window time.Duration) {
	s.activeWindow = window
}

// RefreshResolver loads the nodes, the observers known to be listeners only and
// the stored links of the configured window, and publishes a resolver over them.
// When it fails the previous resolver stays in use.
func (s *Store) RefreshResolver(ctx context.Context, now time.Time) error {
	list, err := s.db.ListAllNodes(ctx)
	if err != nil {
		return fmt.Errorf("list nodes: %w", err)
	}
	nonRelay, err := s.db.GetNonRelayObserverPubkeys(ctx)
	if err != nil {
		return fmt.Errorf("list listener-only observers: %w", err)
	}
	from, to := s.neighborSettings.Window(now)
	links, err := s.db.ListNeighborLinks(ctx, from, to)
	if err != nil {
		return fmt.Errorf("list neighbor links: %w", err)
	}
	if s.activeWindow > 0 {
		list = nodes.ActiveSince(list, now.Add(-s.activeWindow))
	}
	directory := neighbors.NewDirectory(list, nonRelay)
	graph := neighbors.NewGraph(links, directory, now, s.neighborSettings.Options(s.pathTrust, nil))
	s.resolver.Store(neighbors.NewResolver(directory, graph))
	return nil
}

// startResolverRefresh refreshes the resolver once before it returns, so the
// first packet after startup is resolved against real nodes, then every interval
// until the returned stop function is called or ctx ends.
func startResolverRefresh(ctx context.Context, store *Store, interval time.Duration) (stop func()) {
	if err := store.RefreshResolver(ctx, time.Now().UTC()); err != nil {
		log.Printf("[resolver] initial refresh failed, no hop is resolved until the next one succeeds: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if err := store.RefreshResolver(runCtx, time.Now().UTC()); err != nil && runCtx.Err() == nil {
					log.Printf("[resolver] refresh failed, the previous resolver stays in use: %v", err)
				}
			}
		}
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}
}

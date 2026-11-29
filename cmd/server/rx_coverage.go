package main

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/OKI-Mesh/CoreScope/api"
	"github.com/OKI-Mesh/CoreScope/internal/coverage"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/gorilla/mux"
)

// coverageCollection shapes the coverage package's cells as the GeoJSON the map reads.
func coverageCollection(m coverage.Map) api.CoverageFeatureCollection {
	fc := api.CoverageFeatureCollection{Type: "FeatureCollection", Features: make([]api.CoverageFeature, 0, len(m.Cells))}
	for _, c := range m.Cells {
		ring := c.Boundary()
		positions := make(api.CoverageRing, len(ring))
		for i, pt := range ring {
			positions[i] = api.GeoPosition{pt[0], pt[1]}
		}
		nodes := make([]api.CoverageNode, len(c.Nodes))
		for i, n := range c.Nodes {
			nodes[i] = api.CoverageNode{Prefix: n.Prefix, Name: optString(n.Name), Snr: n.SNR, Count: n.Count}
		}
		props := api.CoverageProperties{Cell: c.ID, Count: c.Count, BestSnr: c.BestSNR, HasSig: c.HasSignal, Nodes: nodes}
		if c.NodesTruncated {
			truncated := true
			props.NodesTruncated = &truncated
		}
		fc.Features = append(fc.Features, api.CoverageFeature{
			Type:       "Feature",
			Geometry:   api.CoveragePolygon{Type: "Polygon", Coordinates: []api.CoverageRing{positions}},
			Properties: props,
		})
	}
	if m.Truncated {
		truncated := true
		fc.Truncated = &truncated
	}
	return fc
}

func (s *Server) queryCoverageRows(ctx context.Context, pubkey string, b coverage.BBox) ([]coverage.Reception, error) {
	return s.db.ListCoverageRows(ctx, database.CoverageQuery{
		HeardKeys: coverage.HeardKeyCandidates(pubkey),
		MinLat:    b.MinLat, MaxLat: b.MaxLat, MinLon: b.MinLon, MaxLon: b.MaxLon,
	})
}

// mobileRxStats returns the node-wide reception and distinct-client totals.
func (s *Server) mobileRxStats(ctx context.Context, pubkey string) (count, clients int, err error) {
	return s.db.CountMobileReceptions(ctx, coverage.HeardKeyCandidates(pubkey))
}

// handleNodeRxCoverage serves per-node mobile RX coverage as a GeoJSON hex grid.
func (s *Server) handleNodeRxCoverage(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if !s.requireClientRxCoverage(w, r) {
		return
	}
	pubkey := strings.ToLower(mux.Vars(r)["pubkey"])
	// Mirror handleNodeReach's gate at this same {pubkey}: reject malformed keys,
	// and 404 blacklisted / hidden-prefix nodes. Hiding only the node *name* (via
	// heardKeyResolver) still leaked the GPS hex bins and mobile_receptions /
	// mobile_clients counts for a node the rest of the API hides (#1727 r2).
	if !isHexPubkey(pubkey) {
		writeError(w, http.StatusBadRequest, "invalid pubkey: expected 64 hex chars")
		return
	}
	if (s.cfg != nil && s.cfg.IsBlacklisted(pubkey)) || s.isPubkeyHidden(ctx, pubkey) {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	b, ok := coverage.ParseBBox(r.URL.Query().Get("bbox"))
	if !ok {
		writeError(w, http.StatusBadRequest, "bbox required as minLat,minLon,maxLat,maxLon")
		return
	}
	if s.db == nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable")
		return
	}
	z, _ := strconv.Atoi(r.URL.Query().Get("z"))
	rows, err := s.queryCoverageRows(ctx, pubkey, b)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "query failed")
		return
	}
	fc := coverageCollection(coverage.Aggregate(rows, coverage.Resolution(z), s.heardKeyResolverFor(ctx, rows)))
	// Attach the node-wide reception/contributor totals (#3): the bbox limits the
	// hex features to the current view, but these summarise all of this node's
	// mobile coverage so the UI can show "heard by N clients" regardless of pan.
	count, clients, err := s.mobileRxStats(r.Context(), pubkey)
	if err != nil {
		log.Printf("[coverage] mobile stats for %s: %v", pubkey, err)
	}
	// Absent when zero (the wire format has always omitted them).
	if count != 0 {
		fc.MobileReceptions = &count
	}
	if clients != 0 {
		fc.MobileClients = &clients
	}
	writeJSON(w, fc)
}

package ingestorapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

const testToken = "tok"

func serve(t *testing.T, latest *Latest) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	routes, err := Routes(latest, testToken)
	if err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stats" {
			hits.Add(1)
		}
		routes.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func sample(at time.Time, tx int64) ingeststats.Stats {
	return ingeststats.Stats{
		SampledAt:  &types.WireTimeSeconds{Time: at.UTC().Truncate(time.Second)},
		TxInserted: tx,
		ProcIO:     &ingeststats.IOSample{ReadBytesPerSec: 100, WriteBytesPerSec: 200},
		SourceStatuses: []ingeststats.SourceStatus{
			{Name: "local", Broker: "mqtt://u:pw@broker:1883", Connected: true, PacketsTotal: 9},
		},
		SourceLiveness: map[string]ingeststats.SourceLiveness{"local": {LastReceiptUnix: 5, LastMessageUnix: 6}},
	}
}

func TestClientReadsWhatTheSamplerStored(t *testing.T) {
	latest := &Latest{}
	at := time.Now()
	latest.Store(sample(at, 42))
	srv, _ := serve(t, latest)
	c, err := NewClient(srv.URL, testToken, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got.TxInserted != 42 || got.ProcIO == nil || got.ProcIO.WriteBytesPerSec != 200 ||
		len(got.SourceStatuses) != 1 || got.SourceStatuses[0].Name != "local" || got.SourceLiveness["local"].LastMessageUnix != 6 {
		t.Fatalf("snapshot = %+v", got)
	}
	if sampled, ok := got.SampleTime(); !ok || !sampled.Equal(at.UTC().Truncate(time.Second)) {
		t.Fatalf("sample time = %v ok=%v", sampled, ok)
	}
}

func TestNoSampleYetIsUnavailable(t *testing.T) {
	srv, _ := serve(t, &Latest{})
	c, _ := NewClient(srv.URL, testToken, time.Second)
	if _, err := c.Snapshot(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v", err)
	}
}

func TestWithinTheTTLTheIngestorIsAskedOnce(t *testing.T) {
	latest := &Latest{}
	latest.Store(sample(time.Now(), 1))
	srv, hits := serve(t, latest)
	c, _ := NewClient(srv.URL, testToken, time.Second)
	clock := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return clock }

	for i := 0; i < 50; i++ {
		if _, err := c.Snapshot(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("%d requests inside one ttl, want 1", hits.Load())
	}

	latest.Store(sample(time.Now(), 2))
	clock = clock.Add(1100 * time.Millisecond)
	got, err := c.Snapshot(context.Background())
	if err != nil || got.TxInserted != 2 || hits.Load() != 2 {
		t.Fatalf("after the ttl: tx=%d hits=%d err=%v", got.TxInserted, hits.Load(), err)
	}
}

func TestAFailureIsRememberedForTheTTLToo(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	c, _ := NewClient(url, testToken, time.Second)
	started := time.Now()
	for i := 0; i < 20; i++ {
		if _, err := c.Snapshot(context.Background()); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v", err)
		}
	}
	if time.Since(started) > 1500*time.Millisecond {
		t.Fatalf("20 calls against a dead ingestor took %s: the failure was not cached", time.Since(started))
	}
}

func TestTheStatsNeedTheToken(t *testing.T) {
	latest := &Latest{}
	latest.Store(sample(time.Now(), 1))
	srv, _ := serve(t, latest)
	wrong, _ := NewClient(srv.URL, "other", time.Second)
	if _, err := wrong.Snapshot(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("wrong token: %v", err)
	}
	resp, err := http.Get(srv.URL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d", resp.StatusCode)
	}
	resp, err = http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("healthz: %d", resp.StatusCode)
	}
}

func TestEmptyTokensAndBadURLsAreRefused(t *testing.T) {
	if _, err := Routes(&Latest{}, ""); err == nil {
		t.Error("Routes accepted an empty token")
	}
	if _, err := NewClient("http://x:1", "", time.Second); err == nil {
		t.Error("NewClient accepted an empty token")
	}
	if _, err := NewClient("nope", "t", time.Second); err == nil {
		t.Error("NewClient accepted a bad URL")
	}
}

package main

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/ingestorapi"
	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
)

func TestStatsAPIServesWhatTheSamplerStored(t *testing.T) {
	t.Setenv("INGESTOR_API_LISTEN", "")
	t.Setenv("INTERNAL_API_TOKEN", "")
	latest := &ingestorapi.Latest{}
	latest.Store(ingeststats.Stats{TxInserted: 11})
	srv, err := StartStatsAPI(&config.IngestorAPI{Listen: "127.0.0.1:0", Token: "tok"}, latest)
	if err != nil || srv == nil {
		t.Fatalf("srv=%v err=%v", srv, err)
	}
	defer srv.Stop(time.Second)
	client, err := ingestorapi.NewClient("http://"+srv.Addr().String(), "tok", time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.Snapshot(t.Context())
	if err != nil || got.TxInserted != 11 {
		t.Fatalf("got %+v err %v", got, err)
	}
}

func TestStatsAPIIsOffWithoutAnAddressAndRefusesNoToken(t *testing.T) {
	t.Setenv("INGESTOR_API_LISTEN", "")
	t.Setenv("INTERNAL_API_TOKEN", "")
	if srv, err := StartStatsAPI(nil, &ingestorapi.Latest{}); srv != nil || err != nil {
		t.Fatalf("srv=%v err=%v", srv, err)
	}
	if _, err := StartStatsAPI(&config.IngestorAPI{Listen: "127.0.0.1:0"}, &ingestorapi.Latest{}); err == nil {
		t.Fatal("expected an error without a token")
	}
}

package main

import (
	"context"
	"github.com/OKI-Mesh/CoreScope/internal/nodes"
	"github.com/prometheus/client_golang/prometheus"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/analyticsapi"
	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

func testMetrics() *Metrics { return NewMetrics(prometheus.NewRegistry()) }

func seedNode(t *testing.T, db *database.DB, pubkey string) {
	t.Helper()
	now := time.Now().UTC()
	err := db.CreateOrUpdateNode(dbtest.TestCtx(t), nodes.Input{
		PublicKey: pubkey, Name: "n-" + pubkey, Role: types.RoleRepeater, RxTime: now, IngestNow: now,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestInternalAPIDeletesTheConfirmedNodes(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	const a, b, c = "aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc"
	for _, pk := range []string{a, b, c} {
		seedNode(t, db, pk)
	}

	api, err := StartInternalAPI(ctx, db, &config.InternalAPI{Listen: "127.0.0.1:0", Token: "tok"}, testMetrics())
	if err != nil {
		t.Fatal(err)
	}
	defer api.Stop()
	client, err := analyticsapi.NewClient("http://"+api.Addr().String(), "tok")
	if err != nil {
		t.Fatal(err)
	}

	id, err := client.Submit(ctx, []string{"AAAAAAAAAA", "dddddddddd"})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := client.Status(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == analyticsapi.Done {
			if st.Deleted != 1 {
				t.Fatalf("deleted = %d, want 1: the unknown key matches nothing", st.Deleted)
			}
			break
		}
		if st.State == analyticsapi.Failed || time.Now().After(deadline) {
			t.Fatalf("status = %+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if dbtest.CountWhere(t, db, "nodes", "public_key = $1", a) != 0 || dbtest.CountRows(t, db, "nodes") != 2 {
		t.Error("only node a should be gone")
	}
}

func TestInternalAPIIsOffWithoutAListenAddress(t *testing.T) {
	t.Setenv("INTERNAL_API_LISTEN", "")
	api, err := StartInternalAPI(context.Background(), nil, &config.InternalAPI{Token: "tok"}, testMetrics())
	if err != nil || api != nil {
		t.Fatalf("api=%v err=%v", api, err)
	}
	api, err = StartInternalAPI(context.Background(), nil, nil, testMetrics())
	if err != nil || api != nil {
		t.Fatalf("api=%v err=%v", api, err)
	}
}

func TestInternalAPIRefusesToStartWithoutAToken(t *testing.T) {
	t.Setenv("INTERNAL_API_TOKEN", "")
	db := dbtest.New(t)
	if _, err := StartInternalAPI(dbtest.TestCtx(t), db, &config.InternalAPI{Listen: "127.0.0.1:0"}, testMetrics()); err == nil {
		t.Fatal("expected error")
	}
}

func TestInternalAPIListensWhereTheEnvironmentSays(t *testing.T) {
	t.Setenv("INTERNAL_API_LISTEN", "127.0.0.1:0")
	t.Setenv("INTERNAL_API_TOKEN", "from-env")
	db := dbtest.New(t)
	api, err := StartInternalAPI(dbtest.TestCtx(t), db, nil, testMetrics())
	if err != nil || api == nil {
		t.Fatalf("api=%v err=%v", api, err)
	}
	defer api.Stop()
	client, err := analyticsapi.NewClient("http://"+api.Addr().String(), "from-env")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Submit(dbtest.TestCtx(t), nil); err != nil {
		t.Fatal(err)
	}
}

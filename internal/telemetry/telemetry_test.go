package telemetry

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/httpserve"
	"github.com/prometheus/client_golang/prometheus"
)

func get(t *testing.T, url, token string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestMetricsNeedTheTokenAndIncludeRegisteredCollectors(t *testing.T) {
	t.Setenv("TELEMETRY_LISTEN", "")
	t.Setenv("TELEMETRY_TOKEN", "")
	reg := NewRegistry()
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "corescope_test_total", Help: "test"})
	reg.MustRegister(c)
	c.Add(3)

	srv, err := Start(&config.Telemetry{Listen: "127.0.0.1:0", Token: "tok"}, reg)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop(time.Second)
	base := "http://" + srv.Addr().String()

	if code, _ := get(t, base+"/metrics", ""); code != http.StatusUnauthorized {
		t.Errorf("no token: %d", code)
	}
	if code, _ := get(t, base+"/metrics", "wrong"); code != http.StatusUnauthorized {
		t.Errorf("wrong token: %d", code)
	}
	code, body := get(t, base+"/metrics", "tok")
	if code != http.StatusOK || !strings.Contains(body, "corescope_test_total 3") || !strings.Contains(body, "go_goroutines") {
		t.Errorf("code %d body %.200s", code, body)
	}
	if code, _ := get(t, base+"/healthz", ""); code != http.StatusNoContent {
		t.Errorf("healthz: %d", code)
	}
}

func TestOffWithoutAnAddressAndRefusedWithoutAToken(t *testing.T) {
	t.Setenv("TELEMETRY_LISTEN", "")
	t.Setenv("TELEMETRY_TOKEN", "")
	if s, err := Start(nil, NewRegistry()); s != nil || err != nil {
		t.Fatalf("s=%v err=%v", s, err)
	}
	if _, err := Start(&config.Telemetry{Listen: "127.0.0.1:0"}, NewRegistry()); err == nil {
		t.Fatal("expected an error without a token")
	}
	var none *httpserve.Server
	none.Stop(time.Second)
}

func TestEnvironmentSuppliesTheAddressAndToken(t *testing.T) {
	t.Setenv("TELEMETRY_LISTEN", "127.0.0.1:0")
	t.Setenv("TELEMETRY_TOKEN", "envtok")
	srv, err := Start(nil, NewRegistry())
	if err != nil || srv == nil {
		t.Fatalf("srv=%v err=%v", srv, err)
	}
	defer srv.Stop(time.Second)
	if code, _ := get(t, "http://"+srv.Addr().String()+"/metrics", "envtok"); code != http.StatusOK {
		t.Fatalf("code %d", code)
	}
}

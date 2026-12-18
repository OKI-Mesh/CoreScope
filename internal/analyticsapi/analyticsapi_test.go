package analyticsapi

import (
	"context"
	"errors"
	"github.com/OKI-Mesh/CoreScope/internal/multibyte"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const testToken = "s3cret-token"

type recorder struct {
	mu      sync.Mutex
	got     [][]string
	release chan struct{}
	deleted int64
	err     error

	snaps       []multibyte.Snapshot
	persistErr  error
	persistDone multibyte.Result
}

func (r *recorder) persist(ctx context.Context, snap multibyte.Snapshot) (multibyte.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snaps = append(r.snaps, snap)
	res := r.persistDone
	res.Read = len(snap)
	return res, r.persistErr
}

func (r *recorder) deleteNodes(ctx context.Context, pubkeys []string) (int64, error) {
	if r.release != nil {
		<-r.release
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, pubkeys)
	return r.deleted, r.err
}

func newServer(t *testing.T, rec *recorder) (*Client, *Jobs) {
	t.Helper()
	jobs := NewJobs(rec.deleteNodes)
	h, err := NewHandler(context.Background(), jobs, testToken, nil, rec.persist)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL, testToken)
	if err != nil {
		t.Fatal(err)
	}
	return c, jobs
}

func waitFor(t *testing.T, c *Client, id string, want State) Status {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := c.Status(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == want {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("state = %s, want %s", st.State, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSubmitRunsTheDeleteAndReportsTheCount(t *testing.T) {
	rec := &recorder{deleted: 2}
	c, jobs := newServer(t, rec)
	id, err := c.Submit(context.Background(), []string{"aa", "bb"})
	if err != nil {
		t.Fatal(err)
	}
	st := waitFor(t, c, id, Done)
	if st.Deleted != 2 || st.CompletedAt == nil || st.Error != "" {
		t.Fatalf("status = %+v", st)
	}
	jobs.Wait()
	if len(rec.got) != 1 || strings.Join(rec.got[0], ",") != "aa,bb" {
		t.Fatalf("delete got %v", rec.got)
	}
}

func TestStatusIsPendingWhileTheDeleteRuns(t *testing.T) {
	rec := &recorder{release: make(chan struct{})}
	c, jobs := newServer(t, rec)
	id, err := c.Submit(context.Background(), []string{"aa"})
	if err != nil {
		t.Fatal(err)
	}
	st, err := c.Status(context.Background(), id)
	if err != nil || st.State != Pending || st.CompletedAt != nil {
		t.Fatalf("status = %+v err = %v", st, err)
	}
	close(rec.release)
	jobs.Wait()
	waitFor(t, c, id, Done)
}

func TestAFailedDeleteIsReported(t *testing.T) {
	rec := &recorder{err: errors.New("disk on fire")}
	c, _ := newServer(t, rec)
	id, err := c.Submit(context.Background(), []string{"aa"})
	if err != nil {
		t.Fatal(err)
	}
	st := waitFor(t, c, id, Failed)
	if st.Error != "disk on fire" {
		t.Fatalf("status = %+v", st)
	}
}

func TestUnknownIDIsNotFoundAndMalformedIDIsRejected(t *testing.T) {
	c, _ := newServer(t, &recorder{})
	if _, err := c.Status(context.Background(), "deadbeefdeadbeef"); !errors.Is(err, ErrUnknownID) {
		t.Fatalf("err = %v", err)
	}
	if _, err := c.Status(context.Background(), "../etc"); !errors.Is(err, ErrRejected) && !errors.Is(err, ErrUnknownID) {
		t.Fatalf("err = %v", err)
	}
}

func TestEmptyRequestFinishesWithNothingDeleted(t *testing.T) {
	c, _ := newServer(t, &recorder{})
	id, err := c.Submit(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if st := waitFor(t, c, id, Done); st.Deleted != 0 {
		t.Fatalf("status = %+v", st)
	}
}

func TestMalformedBodyIsRejected(t *testing.T) {
	jobs := NewJobs((&recorder{}).deleteNodes)
	h, _ := NewHandler(context.Background(), jobs, testToken, nil, (&recorder{}).persist)
	srv := httptest.NewServer(h.Routes())
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/prune", strings.NewReader("{"))
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestWrongOrMissingTokenIsRefusedAndNothingRuns(t *testing.T) {
	rec := &recorder{}
	jobs := NewJobs(rec.deleteNodes)
	h, _ := NewHandler(context.Background(), jobs, testToken, nil, (&recorder{}).persist)
	srv := httptest.NewServer(h.Routes())
	defer srv.Close()

	wrong, _ := NewClient(srv.URL, "other")
	if _, err := wrong.Submit(context.Background(), []string{"aa"}); !errors.Is(err, ErrRejected) {
		t.Fatalf("wrong token: %v", err)
	}
	resp, err := http.Post(srv.URL+"/prune", "application/json", strings.NewReader(`{"pubkeys":["aa"]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: status %d", resp.StatusCode)
	}
	jobs.Wait()
	if len(rec.got) != 0 {
		t.Fatalf("a refused request ran a delete: %v", rec.got)
	}
}

func TestHealthRoutesNeedNoToken(t *testing.T) {
	jobs := NewJobs((&recorder{}).deleteNodes)
	down := errors.New("db down")
	h, _ := NewHandler(context.Background(), jobs, testToken, func(context.Context) error { return down }, (&recorder{}).persist)
	srv := httptest.NewServer(h.Routes())
	defer srv.Close()
	for path, want := range map[string]int{"/healthz": 204, "/readyz": 503} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s = %d, want %d", path, resp.StatusCode, want)
		}
	}
}

func TestAnEmptyTokenIsRefusedAtStartup(t *testing.T) {
	if _, err := NewHandler(context.Background(), NewJobs((&recorder{}).deleteNodes), "", nil, (&recorder{}).persist); err == nil {
		t.Fatal("expected error")
	}
	if _, err := NewClient("http://x:1", ""); err == nil {
		t.Fatal("expected error")
	}
	if _, err := NewClient("not a url", "t"); err == nil {
		t.Fatal("expected error")
	}
}

func TestUnreachableAnalyticsIsUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	c, _ := NewClient(url, testToken)
	if _, err := c.Submit(context.Background(), []string{"aa"}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v", err)
	}
}

func TestFinishedRequestsAreEvictedAfterADay(t *testing.T) {
	rec := &recorder{}
	jobs := NewJobs(rec.deleteNodes)
	clock := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	jobs.now = func() time.Time { return clock }
	old, err := jobs.Submit(context.Background(), []string{"aa"})
	if err != nil {
		t.Fatal(err)
	}
	jobs.Wait()
	clock = clock.Add(25 * time.Hour)
	if _, err := jobs.Submit(context.Background(), []string{"bb"}); err != nil {
		t.Fatal(err)
	}
	jobs.Wait()
	if _, err := jobs.Get(old); !errors.Is(err, ErrUnknownID) {
		t.Fatalf("old request still readable: %v", err)
	}
}

func TestMultibyteCapsAreHandedToPersist(t *testing.T) {
	rec := &recorder{persistDone: multibyte.Result{Updated: 1, Skipped: 1}}
	c, _ := newServer(t, rec)
	snap := multibyte.Snapshot{
		{PublicKey: "aa11", Status: "confirmed", Evidence: "advert"},
		{PublicKey: "bb22", Status: "unknown"},
	}
	res, err := c.SubmitMultibyte(context.Background(), snap)
	if err != nil {
		t.Fatal(err)
	}
	if res.Read != 2 || res.Updated != 1 || res.Skipped != 1 {
		t.Errorf("result = %+v, want read 2, updated 1, skipped 1", res)
	}
	if len(rec.snaps) != 1 || len(rec.snaps[0]) != 2 || rec.snaps[0][0].PublicKey != "aa11" || rec.snaps[0][0].Evidence != "advert" {
		t.Errorf("persist saw %+v", rec.snaps)
	}
}

func TestMultibyteCapsFailureIsAnUnavailableError(t *testing.T) {
	rec := &recorder{persistErr: errors.New("db down")}
	c, _ := newServer(t, rec)
	if _, err := c.SubmitMultibyte(context.Background(), multibyte.Snapshot{{PublicKey: "aa11", Status: "confirmed"}}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

func TestMultibyteCapsNeedTheToken(t *testing.T) {
	rec := &recorder{}
	c, _ := newServer(t, rec)
	bad, err := NewClient(c.base, "wrong")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bad.SubmitMultibyte(context.Background(), multibyte.Snapshot{{PublicKey: "aa11", Status: "confirmed"}}); !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want ErrRejected", err)
	}
	if len(rec.snaps) != 0 {
		t.Fatalf("a refused request reached persist: %v", rec.snaps)
	}
}

package retention

import (
	"testing"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/observers"
)

// A run that marked an observer inactive and then failed to delete its metrics
// leaves nothing to mark on the next run. The next run must still delete them.
func TestPruneDeletesTheMetricsOfAnObserverAnEarlierRunAlreadyHid(t *testing.T) {
	db := dbtest.New(t)
	ctx := dbtest.TestCtx(t)
	now := time.Now().UTC()
	inactiveObserver(t, db, "obs-hidden", now, 30)
	noise := -110.0
	if err := db.CreateOrUpdateObserverMetrics(ctx, observers.MetricsInput{ObserverID: "obs-hidden", Timestamp: now, NoiseFloor: &noise}); err != nil {
		t.Fatal(err)
	}

	res, err := Policy{Observers: observers.NewRetention(14, 0)}.Prune(ctx, db, now)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObserversInactive != 0 {
		t.Errorf("hid %d observers, want 0: the observer was already hidden", res.ObserversInactive)
	}
	if res.ObserverMetrics != 1 {
		t.Errorf("deleted %d metrics, want 1", res.ObserverMetrics)
	}
	if n := dbtest.CountWhere(t, db, "observer_metrics", "observer_id = $1", "obs-hidden"); n != 0 {
		t.Errorf("obs-hidden still has %d metrics", n)
	}
}

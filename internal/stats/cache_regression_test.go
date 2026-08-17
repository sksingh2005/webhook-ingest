package stats_test

import (
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRestoreSeedsDurableTotals(t *testing.T) {
	c := stats.NewCache()
	c.Restore("acc_1", stats.AccountStats{CallCount: 8, TotalDurationSec: 360})
	c.Record("acc_1", 40)

	got := c.Get("acc_1")
	if got.CallCount != 9 || got.TotalDurationSec != 400 {
		t.Fatalf("got %+v, want CallCount=9 TotalDurationSec=400", got)
	}
}

package stats_test

import (
	"sync"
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

func TestCacheRecordIsSafeForConcurrentWebhooks(t *testing.T) {
	c := stats.NewCache()
	const writers = 16
	const recordsPerWriter = 100

	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range recordsPerWriter {
				c.Record("acc_1", 2)
			}
		}()
	}
	wg.Wait()

	got := c.Get("acc_1")
	if got.CallCount != writers*recordsPerWriter || got.TotalDurationSec != 2*writers*recordsPerWriter {
		t.Fatalf("got %+v, want CallCount=%d TotalDurationSec=%d", got, writers*recordsPerWriter, 2*writers*recordsPerWriter)
	}
}

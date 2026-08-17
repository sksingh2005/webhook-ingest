package store_test

import (
	"context"
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

func TestApplyEventIsAtomicAndIdempotentUnderConcurrency(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{}`),
	}

	const deliveries = 16
	results := make(chan bool, deliveries)
	errs := make(chan error, deliveries)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range deliveries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			applied, err := s.ApplyEvent(context.Background(), evt)
			results <- applied
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	applied := 0
	for result := range results {
		if result {
			applied++
		}
	}
	for err := range errs {
		if err != nil {
			t.Fatalf("ApplyEvent: %v", err)
		}
	}
	if applied != 1 {
		t.Fatalf("applied %d deliveries, want 1", applied)
	}

	var events int
	if err := s.Pool().QueryRow(context.Background(), `SELECT count(*) FROM events WHERE event_id = $1`, eventID).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 1 {
		t.Fatalf("stored %d events, want 1", events)
	}
	got, err := s.AccountStats(context.Background(), accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 10 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=10", got)
	}
}

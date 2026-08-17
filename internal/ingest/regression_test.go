package ingest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/testutil"
)

func regressionEventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{"event_id":%q,"call_id":%q,"account_id":%q,"status":"completed","duration_sec":143,"recording_url":"https://recordings.example.com/%s.wav","occurred_at":"2026-08-13T09:12:00Z"}`,
		eventID, callID, accountID, callID)
}

func TestConcurrentDuplicateDeliveryIsCountedOnce(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	body := regressionEventJSON(eventID, callID, accountID)

	const deliveries = 16
	start := make(chan struct{})
	errs := make(chan error, deliveries)
	var wg sync.WaitGroup
	for range deliveries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := http.Post(srv.URL+"/webhooks/calls", "application/json", strings.NewReader(body))
			if err == nil {
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					err = fmt.Errorf("got status %d, want 200", resp.StatusCode)
				}
			}
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	ctx := context.Background()
	var events int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 1 {
		t.Fatalf("stored %d events, want 1", events)
	}
	stats, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if stats.CallCount != 1 || stats.TotalDurationSec != 143 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=143", stats)
	}
}

func TestRecordingJobCompletesAfterRequestReturns(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	resp, err := http.Post(srv.URL+"/webhooks/calls", "application/json", strings.NewReader(regressionEventJSON(eventID, callID, accountID)))
	if err != nil {
		t.Fatalf("post webhook: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var processed bool
		err := st.Pool().QueryRow(context.Background(),
			`SELECT recording_processed FROM calls WHERE call_id = $1`, callID).Scan(&processed)
		if err != nil {
			t.Fatalf("read recording state: %v", err)
		}
		if processed {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("recording was not marked processed after the HTTP request completed")
}

func TestStatsAreRestoredForANewServiceInstance(t *testing.T) {
	first, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	resp, err := http.Post(first.URL+"/webhooks/calls", "application/json", strings.NewReader(regressionEventJSON(eventID, callID, accountID)))
	if err != nil {
		t.Fatalf("post webhook: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	first.Close()

	second, _ := testutil.NewServer(t)
	statsResponse, err := http.Get(second.URL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer statsResponse.Body.Close()
	var got struct {
		CallCount        int64 `json:"call_count"`
		TotalDurationSec int64 `json:"total_duration_sec"`
	}
	if err := json.NewDecoder(statsResponse.Body).Decode(&got); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 143 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=143", got)
	}
}

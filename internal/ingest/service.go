// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
	"github.com/redis/go-redis/v9"
)

const (
	recordingWork      = 50 * time.Millisecond
	recordingPollEvery = 100 * time.Millisecond
	recordingLease     = time.Minute
	recordingRetryWait = time.Second
	recordingBatchSize = 10
)

// Service ingests webhook deliveries and owns the durable recording worker.
type Service struct {
	store *store.Store
	cache *stats.Cache
	log   *slog.Logger

	workerCtx    context.Context
	stopWorker   context.CancelFunc
	workerWG     sync.WaitGroup
	shutdownOnce sync.Once
}

// New builds a Service and starts recovery-capable recording processing. Redis
// remains an injected dependency for compatibility with the service wiring; the
// Postgres job table is intentionally the source of truth for pending work.
func New(s *store.Store, c *stats.Cache, _ *redis.Client, log *slog.Logger) *Service {
	workerCtx, stopWorker := context.WithCancel(context.Background())
	svc := &Service{
		store:      s,
		cache:      c,
		log:        log,
		workerCtx:  workerCtx,
		stopWorker: stopWorker,
	}
	svc.workerWG.Add(1)
	go svc.runRecordingWorker()
	return svc
}

// Close stops background work. Any job interrupted during shutdown is released
// immediately, so the next process can resume it instead of waiting for a lease.
func (s *Service) Close() {
	s.shutdownOnce.Do(func() {
		s.stopWorker()
		s.workerWG.Wait()
	})
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// Ingest persists a delivery and every state change as one database transaction.
// A duplicate event ID is a successful no-op, so the provider can retry safely.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	applied, err := s.store.ApplyEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !applied {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	// The cache is changed only after the durable transaction has committed.
	s.cache.Record(rec.AccountID, rec.DurationSec)
	return nil
}

func (s *Service) runRecordingWorker() {
	defer s.workerWG.Done()

	ticker := time.NewTicker(recordingPollEvery)
	defer ticker.Stop()
	for {
		if !s.processReadyRecordings() {
			return
		}
		select {
		case <-s.workerCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

// processReadyRecordings returns false once shutdown has been requested.
func (s *Service) processReadyRecordings() bool {
	if err := s.workerCtx.Err(); err != nil {
		return false
	}

	jobs, err := s.store.ClaimRecordingJobs(s.workerCtx, recordingBatchSize, recordingLease)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.log.Error("claim recording jobs", "err", err)
		}
		return s.workerCtx.Err() == nil
	}
	for _, job := range jobs {
		if err := s.processRecording(s.workerCtx, job); err != nil {
			// Background work must never use the HTTP request context. Release with
			// a fresh context because the worker context may be canceled on shutdown.
			if releaseErr := s.store.ReleaseRecordingJob(context.Background(), job.CallID, recordingRetryWait, err); releaseErr != nil {
				s.log.Error("release recording job", "call_id", job.CallID, "err", releaseErr)
			}
			if !errors.Is(err, context.Canceled) {
				s.log.Error("process recording", "call_id", job.CallID, "err", err)
			}
			if s.workerCtx.Err() != nil {
				return false
			}
			continue
		}
		if err := s.store.CompleteRecording(s.workerCtx, job.CallID); err != nil {
			s.log.Error("complete recording job", "call_id", job.CallID, "err", err)
			if releaseErr := s.store.ReleaseRecordingJob(context.Background(), job.CallID, recordingRetryWait, err); releaseErr != nil {
				s.log.Error("release recording job", "call_id", job.CallID, "err", releaseErr)
			}
		}
	}
	return s.workerCtx.Err() == nil
}

// processRecording stands in for downloading and transcoding a recording.
func (s *Service) processRecording(ctx context.Context, job store.RecordingJob) error {
	timer := time.NewTimer(recordingWork)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

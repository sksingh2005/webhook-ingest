// Package store persists webhook events, calls, recording work, and account aggregates.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Event is one call-completion webhook delivery.
type Event struct {
	EventID      string
	CallID       string
	AccountID    string
	Status       string
	DurationSec  int
	RecordingURL string
	OccurredAt   time.Time
	Payload      []byte
}

// Stats is the durable per-account aggregate.
type Stats struct {
	CallCount        int64
	TotalDurationSec int64
}

// AccountStats identifies a durable aggregate by account.
type AccountStats struct {
	AccountID string
	Stats
}

// RecordingJob is durable background work for a call recording.
type RecordingJob struct {
	CallID string
}

// Store is a Postgres-backed repository.
type Store struct {
	pool *pgxpool.Pool
}

// New opens a connection pool bounded to maxConns.
func New(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	return &Store{pool: pool}, nil
}

// Pool exposes the underlying pool for tests and ad-hoc queries.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close releases all pooled connections.
func (s *Store) Close() { s.pool.Close() }

// EventExists reports whether an event with this ID has already been stored.
func (s *Store) EventExists(ctx context.Context, eventID string) (bool, error) {
	var one int
	err := s.pool.QueryRow(ctx,
		`SELECT 1 FROM events WHERE event_id = $1 LIMIT 1`, eventID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// InsertEvent stores the raw delivery. ApplyEvent is preferred by ingestion because
// it atomically stores the event with every side effect.
func (s *Store) InsertEvent(ctx context.Context, e Event) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO events (event_id, call_id, account_id, payload)
		 VALUES ($1, $2, $3, $4)`,
		e.EventID, e.CallID, e.AccountID, e.Payload)
	return err
}

// ApplyEvent applies a delivery exactly once. The unique event_id index is the
// concurrency-safe idempotency boundary; event, call, aggregate, and recording
// job are committed together or not at all.
func (s *Store) ApplyEvent(ctx context.Context, e Event) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	result, err := tx.Exec(ctx,
		`INSERT INTO events (event_id, call_id, account_id, payload)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.CallID, e.AccountID, e.Payload)
	if err != nil {
		return false, err
	}
	if result.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		return false, nil
	}

	if err := upsertCall(ctx, tx, e); err != nil {
		return false, err
	}
	if e.RecordingURL != "" {
		if _, err := tx.Exec(ctx,
			`INSERT INTO recording_jobs (call_id) VALUES ($1)
			 ON CONFLICT (call_id) DO NOTHING`, e.CallID); err != nil {
			return false, err
		}
	}
	if err := incrementAccountStats(ctx, tx, e.AccountID, e.DurationSec); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// UpsertCall creates or refreshes the call record for an event.
func (s *Store) UpsertCall(ctx context.Context, e Event) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO calls (call_id, account_id, status, duration_sec, recording_url, updated_at)
		 VALUES ($1, $2, $3, $4, $5, now())
		 ON CONFLICT (call_id) DO UPDATE SET
		     status = EXCLUDED.status,
		     duration_sec = EXCLUDED.duration_sec,
		     recording_url = EXCLUDED.recording_url,
		     updated_at = now()`,
		e.CallID, e.AccountID, e.Status, e.DurationSec, e.RecordingURL)
	return err
}

func upsertCall(ctx context.Context, tx pgx.Tx, e Event) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO calls (call_id, account_id, status, duration_sec, recording_url, updated_at)
		 VALUES ($1, $2, $3, $4, $5, now())
		 ON CONFLICT (call_id) DO UPDATE SET
		     status = EXCLUDED.status,
		     duration_sec = EXCLUDED.duration_sec,
		     recording_url = EXCLUDED.recording_url,
		     updated_at = now()`,
		e.CallID, e.AccountID, e.Status, e.DurationSec, e.RecordingURL)
	return err
}

// MarkRecordingProcessed flags the call's recording as handled.
func (s *Store) MarkRecordingProcessed(ctx context.Context, callID string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE calls SET recording_processed = TRUE, updated_at = now()
		 WHERE call_id = $1`, callID)
	return err
}

// IncrementAccountStats folds one call into the durable aggregate.
func (s *Store) IncrementAccountStats(ctx context.Context, accountID string, durationSec int) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO account_stats (account_id, call_count, total_duration_sec)
		 VALUES ($1, 1, $2)
		 ON CONFLICT (account_id) DO UPDATE SET
		     call_count = account_stats.call_count + 1,
		     total_duration_sec = account_stats.total_duration_sec + EXCLUDED.total_duration_sec`,
		accountID, durationSec)
	return err
}

func incrementAccountStats(ctx context.Context, tx pgx.Tx, accountID string, durationSec int) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO account_stats (account_id, call_count, total_duration_sec)
		 VALUES ($1, 1, $2)
		 ON CONFLICT (account_id) DO UPDATE SET
		     call_count = account_stats.call_count + 1,
		     total_duration_sec = account_stats.total_duration_sec + EXCLUDED.total_duration_sec`,
		accountID, durationSec)
	return err
}

// AccountStats reads the durable aggregate. A missing account reads as zero.
func (s *Store) AccountStats(ctx context.Context, accountID string) (Stats, error) {
	var st Stats
	err := s.pool.QueryRow(ctx,
		`SELECT call_count, total_duration_sec FROM account_stats WHERE account_id = $1`, accountID).
		Scan(&st.CallCount, &st.TotalDurationSec)
	if errors.Is(err, pgx.ErrNoRows) {
		return Stats{}, nil
	}
	if err != nil {
		return Stats{}, err
	}
	return st, nil
}

// AllAccountStats returns every aggregate so callers can restore a hot cache.
func (s *Store) AllAccountStats(ctx context.Context) ([]AccountStats, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT account_id, call_count, total_duration_sec FROM account_stats`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []AccountStats
	for rows.Next() {
		var st AccountStats
		if err := rows.Scan(&st.AccountID, &st.CallCount, &st.TotalDurationSec); err != nil {
			return nil, err
		}
		stats = append(stats, st)
	}
	return stats, rows.Err()
}

// ClaimRecordingJobs leases pending work. SKIP LOCKED lets multiple service
// instances share the queue without processing the same job at the same time.
func (s *Store) ClaimRecordingJobs(ctx context.Context, limit int, lease time.Duration) ([]RecordingJob, error) {
	rows, err := s.pool.Query(ctx,
		`WITH candidates AS (
			SELECT call_id
			FROM recording_jobs
			WHERE processed_at IS NULL
			  AND available_at <= now()
			  AND (locked_until IS NULL OR locked_until < now())
			ORDER BY available_at, created_at
			FOR UPDATE SKIP LOCKED
			LIMIT $1
		)
		UPDATE recording_jobs AS jobs
		SET locked_until = now() + $2::interval,
		    attempts = attempts + 1,
		    last_error = NULL
		FROM candidates
		WHERE jobs.call_id = candidates.call_id
		RETURNING jobs.call_id`, limit, fmt.Sprintf("%f seconds", lease.Seconds()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []RecordingJob
	for rows.Next() {
		var job RecordingJob
		if err := rows.Scan(&job.CallID); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

// CompleteRecording atomically marks both the call and its durable work item done.
func (s *Store) CompleteRecording(ctx context.Context, callID string) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx,
		`UPDATE calls SET recording_processed = TRUE, updated_at = now() WHERE call_id = $1`, callID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE recording_jobs
		 SET processed_at = now(), locked_until = NULL
		 WHERE call_id = $1`, callID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ReleaseRecordingJob makes a failed or interrupted job retryable.
func (s *Store) ReleaseRecordingJob(ctx context.Context, callID string, retryAfter time.Duration, cause error) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE recording_jobs
		 SET locked_until = NULL,
		     available_at = now() + $2::interval,
		     last_error = $3
		 WHERE call_id = $1 AND processed_at IS NULL`,
		callID, fmt.Sprintf("%f seconds", retryAfter.Seconds()), cause.Error())
	return err
}

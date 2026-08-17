-- Keep the first persisted copy of every historical delivery, then make the
-- provider event ID the database-enforced idempotency key.
DELETE FROM events AS duplicate
USING events AS original
WHERE duplicate.event_id = original.event_id
  AND duplicate.id > original.id;

CREATE UNIQUE INDEX IF NOT EXISTS events_event_id_key ON events (event_id);

-- Repair aggregates that may have been inflated by historical redeliveries.
DELETE FROM account_stats;
INSERT INTO account_stats (account_id, call_count, total_duration_sec)
SELECT account_id, count(*), coalesce(sum(duration_sec), 0)
FROM calls
GROUP BY account_id;

-- Recording processing must survive process exits and be safely claimed by
-- only one worker at a time.
CREATE TABLE IF NOT EXISTS recording_jobs (
    call_id      TEXT PRIMARY KEY REFERENCES calls(call_id) ON DELETE CASCADE,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until TIMESTAMPTZ,
    attempts     INTEGER NOT NULL DEFAULT 0,
    last_error   TEXT,
    processed_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_recording_jobs_ready
    ON recording_jobs (available_at)
    WHERE processed_at IS NULL;

-- Resume any recordings accepted before durable jobs were introduced.
INSERT INTO recording_jobs (call_id)
SELECT call_id
FROM calls
WHERE recording_url IS NOT NULL
  AND recording_url <> ''
  AND recording_processed = FALSE
ON CONFLICT (call_id) DO NOTHING;

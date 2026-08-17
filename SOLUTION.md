# Solution

The duplicate check was a race: it read `events` and inserted later, with no
unique constraint on `event_id`. Concurrent provider retries could all observe
the missing row, create duplicate events, and independently increment the
aggregate. Ingestion now uses a unique PostgreSQL index as the idempotency key
and an `INSERT ... ON CONFLICT DO NOTHING` inside a transaction. A successful
insert creates/updates the call, increments the durable aggregate, and queues
recording work in that same transaction. A conflict is deliberately a `200`
no-op. This makes every retry safe even across processes and deployments; no
cache or process-local lock participates in correctness. The migration also
removes historical duplicate event rows and rebuilds aggregates from the
durable, one-row-per-call table.

The stats cache had two separate problems: `Record` wrote a shared map without
holding its mutex, and a new process always started empty although the endpoint
served that cache. Cache writes are now synchronized and startup restores it
from `account_stats` before accepting traffic.

Recording processing was spawned with the request context. `net/http` cancels
that context when the handler returns, so the asynchronous update failed; its
error was discarded. A deployment also killed every in-memory goroutine. The
transaction now persists a `recording_jobs` row, and a worker claims jobs with
Postgres `FOR UPDATE SKIP LOCKED` plus a lease. Jobs survive restarts, failures
are logged and released for retry, and shutdown releases interrupted work for
the next instance.

I chose Postgres over Redis deduplication because the event, call, aggregate,
and recording job need one atomic commit. Redis `SETNX` can expire or leave a
dedup key behind when the database write fails, requiring a second recovery
protocol. A process-local lock has neither cross-instance safety nor restart
durability. The database constraint is simple, durable, race-safe, and gives
the provider retry semantics directly.

At 10,000 webhooks/sec I would partition/shard the event and job tables,
batch aggregate updates or stream them to a separate aggregate consumer, add
bounded worker concurrency and exponential retry/backoff, and replace the
single-process cache with a shared/read-model store. I would also add metrics
and alerting for duplicate rate, job age, lease expiry, and retry failures.

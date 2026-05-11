# crawler-engine

Rust orchestrator for the crawl system. Owns the queue, workers, rate limiting, retries, and persistence. Calls `node-scraper` for the actual page work.

## Endpoints

- `GET /healthz` — liveness
- `GET /metrics` — Prometheus exposition format (public — keep on a private network)
- `POST /crawl` — enqueue a job; returns `{ job_id, state }`
- `GET /jobs?limit=50` — recent jobs
- `GET /jobs/:id` — single job (with state, attempts, last_error, result_id)

### `POST /crawl`

```json
{
  "url": "https://example.com",
  "strategy": "generic",
  "wait_for": "main",
  "scroll": false,
  "captured_requests": ["/api/", "graphql"],
  "headers": { "X-Tenant": "abc" }
}
```

Returns:

```json
{ "job_id": "9c3...", "state": "queued" }
```

## Architecture

```
HTTP → API (axum)
        │
        ├─ insert job row (Postgres)
        └─ push to JobQueue (in-memory mpsc; trait-based, swap with Redis)
                     │
                     ▼
            Worker pool (N tokio tasks)
                     │
                     ├─ per-host token-bucket rate limit
                     ├─ POST node-scraper /scrape (reqwest, timeout)
                     ├─ classify error (transient → backoff requeue, terminal → fail)
                     └─ store result (dedupe by sha256(url))
```

## Modules

| Module | Responsibility |
|---|---|
| `config` | Env-driven settings, no globals |
| `domain` | Job, JobState, ScrapePayload, ScrapeOutcome |
| `error` | `AppError` with `is_transient()`; `IntoResponse` for axum |
| `queue` | `JobQueue` trait + two impls: `memory` (single-process mpsc) and `redis` (ready LIST + delayed ZSET + atomic Lua mover). Switch via `QUEUE_KIND` env var. |
| `worker` | Pool of tokio tasks, retry+backoff state machine |
| `recovery` | On boot, reads `queued`/`running` rows from DB and re-enqueues them so a crash doesn't lose jobs |
| `security::auth` | Bearer-token middleware. Active when `AUTH_TOKEN` is set; off otherwise (with a startup warning). Constant-time comparison. |
| `security::ssrf` | At enqueue, validates URL scheme, resolves DNS, rejects loopback/private/link-local/CGNAT/multicast/reserved IPs (v4 + v6). Bypassable via `ALLOW_PRIVATE_TARGETS=true` for local dev. |
| `metrics` | Prometheus exposition at `GET /metrics`. Counters (enqueued, succeeded, failed{reason}, retry, rejected{reason}) + histograms (scrape_duration_seconds, crawl_job_duration_seconds). |
| `rate_limiter` | Per-host governor token bucket |
| `scraper_client` | reqwest client with timeouts; classifies transient vs terminal |
| `storage` | sqlx Postgres; jobs and crawl_results tables; dedupe by URL hash |
| `api` | axum router |

## Run locally

```bash
# Postgres
docker run --rm -d --name crawler-pg -p 5432:5432 \
  -e POSTGRES_USER=crawler -e POSTGRES_PASSWORD=crawler \
  -e POSTGRES_DB=crawler postgres:16

cp .env.example .env
cargo run --release
```

`node-scraper` must be running and reachable at `SCRAPER_BASE_URL`.

## Production

```bash
docker build -t crawler-engine .
docker run --rm -p 8080:8080 --env-file .env crawler-engine
```

## Tests

```bash
# Unit + scraper_client integration (no DB needed)
cargo test

# Recovery integration tests against a real Postgres
CRAWLER_TEST_DATABASE_URL=postgres://crawler:crawler@localhost:55432/crawler \
  cargo test --test recovery -- --test-threads=1
```

The recovery suite truncates the `jobs` and `crawl_results` tables, so point it at a throwaway DB only.

## Design notes

- **Queue trait, not concrete.** `JobQueue` is a trait so swapping in Redis (BLPOP / streams) is a single new module — workers and API don't move.
- **Two-write durability + crash recovery.** Jobs are persisted in Postgres *and* pushed to the queue. On boot, `recovery::recover_orphaned_jobs` reads any rows in `queued`/`running` state from a previous incarnation and either re-enqueues them (if `attempts < MAX_ATTEMPTS`) or marks them failed (if already at the retry budget). The recovered attempt may double-count against `attempts` — acceptable trade-off for not losing work.
- **Multi-engine safe.** Set `QUEUE_KIND=redis` to share a queue across N engine processes. A Postgres advisory lock (`pg_try_advisory_lock`) gates recovery so only one engine recovers per restart cycle. BLPOP semantics guarantee each job goes to exactly one consumer. Workers poll the queue with a 1s timeout instead of `tokio::select!`-ing on a cancel token, which would otherwise lose items cancelled mid-BLPOP (any lost item is still recoverable through the Postgres state machine on next boot).
- **Transient vs terminal.** Only network timeouts, 408/429, and 5xx are retried. 4xx other than 408/429 is the caller's fault and bubbles out — no point retrying.
- **Backoff.** Exponential, capped, with ±30% jitter to avoid thundering herd.
- **Dedupe.** `crawl_results` is keyed by `url_hash` (sha256). Re-crawls overwrite the row but reuse the id, so jobs that scrape the same URL converge cleanly.
- **Rate limit per host.** Different jobs to the same host share a token bucket; jobs to different hosts run independently. Set `PER_HOST_RPS` based on what target sites tolerate.
- **Worker concurrency.** N tokio tasks pulling from the same channel. Bound your DB pool to `2N + 4`.
- **Graceful shutdown.** SIGTERM cancels the token; in-flight scrapes finish, the queue stops popping, axum drains.

# Architecture

## Why two services

| Concern | Owned by |
|---|---|
| Browser automation, DOM extraction | `node-scraper` (Playwright is a JS-first tool) |
| Job orchestration, queue, persistence, throttling | `crawler-engine` (Rust gives us safe concurrency + zero-overhead async) |
| Inter-service contract | HTTP/JSON (boring on purpose; gRPC is overkill at this scope) |

This split keeps the heavy resource (Chromium) isolated to one service we can scale horizontally and restart independently. The Rust engine never has to know that browsers exist.

## Data flow

```
client ──POST /crawl──► engine ──insert job row──► postgres
                          │
                          └──push──► JobQueue
                                       │
                                       ▼
                                   worker (×N)
                                       │
                                       ├─per-host token bucket
                                       │
                                       ├──POST /scrape──► scraper ──► Chromium
                                       │                      │
                                       │                      └──── DOM, JSON-LD,
                                       │                            captured XHR/GraphQL
                                       │
                                       ├─upsert crawl_results (dedupe by sha256(url))
                                       │
                                       └─update job state (succeeded / failed / re-queued)
```

## Failure model

| Failure | Detection | Action |
|---|---|---|
| Network timeout to scraper | reqwest timeout | transient → exponential backoff requeue |
| Scraper returns 5xx / 408 / 429 | HTTP status | transient → backoff requeue |
| Scraper returns 4xx (other) | HTTP status | terminal → mark `failed` |
| DB write fails | sqlx error | terminal for that attempt → mark `failed` |
| Worker panics | tokio task panic | worker exits, others keep running (TODO: respawn) |
| Engine crashes mid-flight | n/a | job row stays in `running`; v2: re-enqueue on boot |
| Browser crash | scraper returns 5xx | engine treats as transient |

## Backpressure

- Queue capacity: 10,000 (mpsc bounded). When full, `POST /crawl` blocks briefly. Tune to your throughput.
- DB pool: `2 * worker_concurrency + 4`. Workers do at most two queries per scrape (state update + result upsert).
- Per-host rate: token bucket. Jobs to the same host serialize at the configured RPS; jobs to different hosts don't compete.

## Extension points

- **Redis queue**: implement `JobQueue` against Redis streams or `LPUSH`/`BRPOP`. No other change.
- **Auth**: add a `tower::Layer` to the API router. Engine has no built-in auth — assume it's deployed in a private network.
- **Metrics**: wire `metrics-rs` + `axum-prometheus` exporter; emit on enqueue, completion, retry, failure.
- **Result hooks**: add an outbox table + a publisher worker if you want downstream systems to consume crawl results (Kafka, webhook).
- **Sitemap / link expansion**: the engine currently scrapes one URL per job. To recursively crawl, have the worker enqueue child URLs from `result.data.links` after a successful scrape (with depth limit + visited-set in Redis).

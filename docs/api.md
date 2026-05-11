# API Reference

Two services, both speaking JSON.

## crawler-engine (`:8080`)

### `POST /crawl`

Enqueue a crawl job.

**Request**

```json
{
  "url": "https://news.ycombinator.com",
  "strategy": "generic",
  "wait_for": "main",
  "scroll": false,
  "captured_requests": ["/api/", "graphql"],
  "headers": { "X-Tenant": "abc" }
}
```

**Response**

```json
{ "job_id": "01a3...", "state": "queued" }
```

**Errors**

- `400` — invalid URL
- `500` — DB or queue failure

---

### `GET /jobs?limit=50`

Most recent jobs, newest first. `limit` clamped to 1..500.

```json
[
  {
    "id": "01a3...",
    "url": "https://...",
    "payload": { ... },
    "state": "succeeded",
    "attempts": 1,
    "last_error": null,
    "result_id": "9b2...",
    "created_at": "...",
    "updated_at": "..."
  }
]
```

### `GET /jobs/:id`

Same shape as a list element. `404` if not found.

### `GET /healthz`

Returns `200 ok` when the process is up.

---

## node-scraper (`:3000`)

### `POST /scrape`

Synchronous scrape. The engine calls this; you generally don't.

**Request**

```json
{
  "url": "https://example.com",
  "strategy": "generic",
  "waitFor": "main",
  "scroll": false,
  "capturedRequests": ["/api/"],
  "cookies": [{ "name": "sid", "value": "...", "domain": "example.com" }],
  "headers": { "X-Tenant": "abc" }
}
```

**Response**

```json
{
  "url": "...",
  "finalUrl": "...",
  "status": 200,
  "data": { "title": "...", "meta": {}, "headings": [], "links": [], "jsonLd": [], "textPreview": "..." },
  "capturedRequests": [{ "url": "...", "method": "POST", "body": {} }],
  "durationMs": 1234
}
```

### `GET /healthz` · `GET /readyz`

`readyz` confirms the browser is connected (returns 503 if not).

---

## End-to-end example

```bash
# Enqueue
curl -s -X POST localhost:8080/crawl \
  -H 'content-type: application/json' \
  -d '{"url":"https://news.ycombinator.com","scroll":false}'
# {"job_id":"...","state":"queued"}

# Poll
curl -s localhost:8080/jobs/<job_id> | jq

# Or list recent
curl -s 'localhost:8080/jobs?limit=10' | jq
```

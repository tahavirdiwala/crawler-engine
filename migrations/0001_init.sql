CREATE TABLE IF NOT EXISTS crawl_results (
    id           UUID PRIMARY KEY,
    url          TEXT NOT NULL,
    url_hash     CHAR(64) NOT NULL UNIQUE,
    final_url    TEXT,
    status       INTEGER,
    data         JSONB NOT NULL,
    captured     JSONB,
    duration_ms  BIGINT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS crawl_results_created_at_idx
    ON crawl_results (created_at DESC);

CREATE TABLE IF NOT EXISTS jobs (
    id           UUID PRIMARY KEY,
    url          TEXT NOT NULL,
    payload      JSONB NOT NULL,
    state        TEXT NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    last_error   TEXT,
    result_id    UUID REFERENCES crawl_results(id) ON DELETE SET NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS jobs_state_idx ON jobs (state, created_at);

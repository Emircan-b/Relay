CREATE TABLE jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue           TEXT NOT NULL,
    type            TEXT NOT NULL,
    payload         JSONB NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'running', 'completed', 'failed', 'dead')),
    priority        INTEGER NOT NULL DEFAULT 0,
    attempt         INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 3,
    last_error      TEXT,
    idempotency_key TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    scheduled_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,

    CONSTRAINT uq_jobs_idempotency_key UNIQUE (idempotency_key)
);

-- Primary fetch index: used by the SKIP LOCKED polling query.
-- Partial index on pending jobs only — keeps it small and fast.
CREATE INDEX idx_jobs_fetchable
    ON jobs (queue, scheduled_at, priority DESC)
    WHERE status = 'pending';

-- For filtering by status (dashboard, list API).
CREATE INDEX idx_jobs_status ON jobs (status);

-- For per-queue stats queries.
CREATE INDEX idx_jobs_queue_status ON jobs (queue, status);

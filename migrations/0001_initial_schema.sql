-- RelayForge Initial D1 (SQLite) Schema

-- 1. Webhook Destinations
CREATE TABLE webhook_destinations (
    id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    normalized_hostname TEXT NOT NULL,
    signing_secret_encrypted TEXT NOT NULL,
    max_attempts INTEGER NOT NULL DEFAULT 4 CHECK (max_attempts >= 1),
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    UNIQUE (id, tenant_id),
    UNIQUE (tenant_id, url)
);

CREATE INDEX idx_destinations_tenant
    ON webhook_destinations (tenant_id, is_active);

CREATE INDEX idx_destinations_hostname
    ON webhook_destinations (normalized_hostname);

-- 2. Webhook Jobs
CREATE TABLE webhook_jobs (
    id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    destination_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    original_event_id TEXT,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    headers_json TEXT,
    status TEXT NOT NULL DEFAULT 'queued' CHECK (
        status IN ('queued', 'processing', 'retrying', 'success', 'failed', 'dead_letter')
    ),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 4 CHECK (max_attempts >= 1),
    next_retry_at TEXT,
    locked_at TEXT,
    lease_expires_at TEXT,
    lock_owner TEXT,
    last_http_status INTEGER,
    last_error TEXT,
    replayed_from_job_id TEXT,
    queue_published_at TEXT,
    dead_lettered_at TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    completed_at TEXT,
    UNIQUE (id, tenant_id),
    UNIQUE (tenant_id, event_id, destination_id),
    FOREIGN KEY (destination_id, tenant_id) REFERENCES webhook_destinations (id, tenant_id),
    FOREIGN KEY (replayed_from_job_id, tenant_id) REFERENCES webhook_jobs (id, tenant_id)
);

CREATE INDEX idx_jobs_destination
    ON webhook_jobs (destination_id, tenant_id);

CREATE INDEX idx_jobs_status_retry
    ON webhook_jobs (status, next_retry_at);

CREATE INDEX idx_jobs_lease_expiry
    ON webhook_jobs (status, lease_expires_at)
    WHERE status = 'processing';

CREATE INDEX idx_jobs_tenant_status
    ON webhook_jobs (tenant_id, status, created_at DESC);

CREATE INDEX idx_jobs_unpublished
    ON webhook_jobs (queue_published_at, created_at)
    WHERE queue_published_at IS NULL;

-- 3. Delivery Attempts
CREATE TABLE delivery_attempts (
    id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    status TEXT NOT NULL DEFAULT 'claimed' CHECK (
        status IN ('claimed', 'in_progress', 'success', 'failed', 'rate_limited', 'timeout', 'unknown')
    ),
    http_status INTEGER,
    response_body_snippet TEXT,
    error_message TEXT,
    started_at TEXT,
    completed_at TEXT,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    UNIQUE (job_id, attempt_number),
    FOREIGN KEY (job_id, tenant_id) REFERENCES webhook_jobs (id, tenant_id)
);

CREATE INDEX idx_attempts_job
    ON delivery_attempts (job_id, attempt_number ASC);

CREATE INDEX idx_attempts_tenant_time
    ON delivery_attempts (tenant_id, started_at DESC);

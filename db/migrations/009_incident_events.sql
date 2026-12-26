CREATE TABLE IF NOT EXISTS incident_events (
    id BIGSERIAL PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    service TEXT NOT NULL,
    route TEXT NOT NULL,
    method TEXT NOT NULL,
    status_code INT NOT NULL,
    correlation_id TEXT,
    message TEXT,
    details JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_incident_events_occurred_at
ON incident_events (occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_incident_events_status_time
ON incident_events (status_code, occurred_at DESC);

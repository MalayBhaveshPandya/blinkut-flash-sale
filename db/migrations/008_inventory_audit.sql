CREATE TABLE IF NOT EXISTS inventory_audit_runs (
    audit_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status TEXT NOT NULL CHECK (status IN ('PASS', 'FAIL')),
    oversell_violations INTEGER NOT NULL DEFAULT 0,
    reservation_drift_count INTEGER NOT NULL DEFAULT 0,
    catalog_drift_count INTEGER NOT NULL DEFAULT 0,
    stale_outbox_count INTEGER NOT NULL DEFAULT 0,
    dlq_depth INTEGER NOT NULL DEFAULT 0,
    refund_required_count INTEGER NOT NULL DEFAULT 0,
    details JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_inventory_audit_runs_checked_at
ON inventory_audit_runs (checked_at DESC);

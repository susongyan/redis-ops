-- ADR-065. Apply before deploying Platform or Worker builds that use placement metadata.
-- Older workers continue writing heartbeat_at alone, invalidating any previous placement.
ALTER TABLE sync_worker_registry
    ADD COLUMN region_code VARCHAR(64) NULL COMMENT 'Optional deployment region code reported by the worker',
    ADD COLUMN idc_code VARCHAR(64) NULL COMMENT 'Optional deployment IDC code within the region',
    ADD COLUMN location_reported_at TIMESTAMP(3) NULL DEFAULT NULL COMMENT 'Heartbeat that reported these codes';

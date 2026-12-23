-- ADR-066. Quiesce legacy FLUSH execution before migrating. Never reissue a reset
-- when the old worker may have sent it but not yet published FULL_SYNCING.
ALTER TABLE sync_runtime
    ADD COLUMN flush_started_epoch VARCHAR(36) NULL COMMENT 'Full sync epoch that may already have sent FLUSHDB';

-- STARTING includes legacy tasks whose action was overwritten by a limits edit.
-- RESUMING also covers ordinary resumes, so only RESTART_FULL is a fresh reset.
UPDATE sync_runtime r JOIN sync_task t ON t.id=r.task_id
SET r.flush_started_epoch=t.full_sync_epoch, r.updated_at=r.updated_at
WHERE t.reset_mode='FLUSH' AND t.full_sync_epoch IS NOT NULL
  AND (t.status='STARTING' OR (t.status='RESUMING' AND t.desired_action='RESTART_FULL'));

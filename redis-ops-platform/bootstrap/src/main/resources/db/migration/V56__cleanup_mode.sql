-- Historical approvals do not carry a deletion-by-name grant.
ALTER TABLE cleanup_governance_task
  ADD COLUMN cleanup_mode VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'STRICT',
  ADD COLUMN accepted_risk VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NULL,
  ADD CONSTRAINT chk_cleanup_mode CHECK (cleanup_mode IN ('STRICT','KEY_NAME')),
  ADD CONSTRAINT chk_cleanup_grant CHECK (accepted_risk IS NULL OR
    (cleanup_mode='KEY_NAME' AND approval_status='APPROVED' AND accepted_risk='DELETE_CHANGED_OR_RECREATED_V1'));

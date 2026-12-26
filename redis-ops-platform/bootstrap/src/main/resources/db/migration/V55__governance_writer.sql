CREATE TABLE governance_writer (
  cluster_id BIGINT NOT NULL,
  database_no INT NOT NULL,
  kind VARCHAR(12) NOT NULL,
  task_id BIGINT NOT NULL,
  task_version BIGINT NOT NULL,
  phase VARCHAR(16) NOT NULL,
  reserved_count INT NOT NULL DEFAULT 0,
  updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (cluster_id,database_no),
  UNIQUE KEY uk_governance_owner (kind,task_id,task_version)
) ENGINE=InnoDB;

ALTER TABLE cleanup_governance_task
  ADD COLUMN confirmed_count BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN unknown_count BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN unsent_count BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN unaffected_count BIGINT NOT NULL DEFAULT 0;

-- Earlier apply runs have no authoritative write ledger. Never infer unused budget from progress.
UPDATE cleanup_governance_task t SET unknown_count=impact_limit, updated_at=updated_at
WHERE EXISTS (SELECT 1 FROM cleanup_governance_run r WHERE r.task_id=t.id
              AND (r.deleted_keys>0 OR r.status='RUNNING'))
   OR EXISTS (SELECT 1 FROM audit_log a WHERE a.action='CLEANUP_GOVERNANCE_START'
              AND a.resource_id=CAST(t.id AS CHAR));

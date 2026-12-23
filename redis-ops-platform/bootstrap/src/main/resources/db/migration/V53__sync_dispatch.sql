-- Process-scoped assignments are short-lived. They do not replace either execution lease.
ALTER TABLE sync_task
    ADD COLUMN dispatch_owner VARCHAR(180) NULL,
    ADD COLUMN dispatch_until DATETIME(3) NULL,
    ADD COLUMN dispatch_kind VARCHAR(16) NULL,
    ADD COLUMN dispatch_job_id BIGINT NULL,
    ADD KEY idx_sync_task_dispatch (dispatch_owner,dispatch_kind,dispatch_until);
ALTER TABLE sync_runtime MODIFY COLUMN lease_owner VARCHAR(180) NULL;
ALTER TABLE sync_worker_registry
    ADD COLUMN runtime_owner VARCHAR(180) NULL,
    ADD COLUMN max_tasks INT NULL,
    ADD COLUMN max_prechecks INT NULL,
    ADD COLUMN dispatch_reported_at DATETIME(3) NULL;
ALTER TABLE async_job ADD KEY idx_async_job_sync_dispatch (biz_id,status,job_type,lease_until);

-- One short transaction at a time on the shared control database. No persistent leader.
CREATE TABLE sync_dispatch_lock (id TINYINT NOT NULL PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO sync_dispatch_lock (id) VALUES (1);

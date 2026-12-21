-- Incremental batch size as a task-level setting (ADR-040 §3 in redis-ops-sync): commands per target
-- transaction on the replication stream. The worker reads it from the task row on every batch, so a
-- limits update applies to the next batch. Platform DDL and API ship before the worker: the new worker
-- selects this column and fails on a schema without it.
ALTER TABLE sync_task
    ADD COLUMN incremental_apply_pipeline_size INT NOT NULL DEFAULT 100 AFTER full_apply_pipeline_size;

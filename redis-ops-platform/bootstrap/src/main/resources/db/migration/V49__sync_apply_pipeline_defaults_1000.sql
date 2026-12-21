-- Both apply pipeline sizes default to 1000 instead of 100 (the full-apply value dates from V8, the
-- incremental one from V48). The platform always writes an explicit size when it creates or updates a
-- task, so this only changes what a row inserted without the column gets; existing rows keep theirs.
ALTER TABLE sync_task
    MODIFY COLUMN full_apply_pipeline_size INT NOT NULL DEFAULT 1000;
ALTER TABLE sync_task
    MODIFY COLUMN incremental_apply_pipeline_size INT NOT NULL DEFAULT 1000;

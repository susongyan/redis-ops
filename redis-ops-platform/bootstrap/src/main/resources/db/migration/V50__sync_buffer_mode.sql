-- Incremental buffer as a task-level choice (ADR-055 in redis-ops-sync). SPOOL: every incremental
-- command on disk, as before. MEMORY: once the applier has caught up the commands pass through memory
-- alone, against a budget of the worker's heap, and the task resumes from what was applied, not from
-- the disk, so the source's replication backlog has to cover a restart (the precheck warns).
-- Manual DDL on the test and production databases (no Flyway at runtime), before any worker that knows
-- the mode is deployed: the new worker selects the column and fails on a schema without it; an older
-- worker ignores it and spools. A task's mode is fixed once its precheck has passed.
ALTER TABLE sync_task
    ADD COLUMN buffer_mode VARCHAR(16) NOT NULL DEFAULT 'SPOOL'
        COMMENT '增量缓冲方式:SPOOL 落盘 / MEMORY 内存直通(ADR-055);默认 SPOOL;预检通过后不可改,启动后固定;worker 每次构建 runner 时读取'
        AFTER incremental_apply_pipeline_size;

-- Worker event actors are 'sync:' followed by the process owner (up to 180 characters).
ALTER TABLE sync_task_event MODIFY COLUMN operator_id VARCHAR(185) NOT NULL;

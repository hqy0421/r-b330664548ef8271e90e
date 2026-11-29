ALTER TABLE executions DROP COLUMN IF EXISTS result_bytes;
ALTER TABLE executions DROP COLUMN IF EXISTS result_hash;
ALTER TABLE executions DROP COLUMN IF EXISTS result_error;
ALTER TABLE executions DROP COLUMN IF EXISTS result_status;

ALTER TABLE jobs DROP COLUMN IF EXISTS result_contract;

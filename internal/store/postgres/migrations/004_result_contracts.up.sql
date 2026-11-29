-- Result artifact contracts and artifact state
--
-- jobs.result_contract holds the operator-supplied expectation for a job's
-- result artifact (result.json). NULL means "artifact optional, valid JSON only"
-- which preserves the semantics of jobs that predate contracts.
ALTER TABLE jobs ADD COLUMN result_contract JSONB;

-- Executions record the artifact evaluation separately from the execution
-- status so missing / invalid / valid artifacts can be told apart.
-- result_status is NULL until an artifact has been evaluated (in-flight work),
-- and is set for every terminal execution that involved result collection.
ALTER TABLE executions ADD COLUMN result_status TEXT
    CHECK (result_status IN ('MISSING', 'INVALID', 'VALID'));
ALTER TABLE executions ADD COLUMN result_error TEXT;   -- clear reason for MISSING/INVALID
ALTER TABLE executions ADD COLUMN result_hash TEXT;    -- SHA-256 of the exact bytes (artifact identity)
ALTER TABLE executions ADD COLUMN result_bytes INT;    -- size of the accepted artifact

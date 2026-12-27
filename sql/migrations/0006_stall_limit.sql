-- Progress-aware bounded retries (ADR 0009, invariant I12). See docs/storage.md.
--
-- Existing rows satisfy the new constraint (limit NULL, counter 0), so no
-- backfill is needed. ADD CONSTRAINT scans jobs under ACCESS EXCLUSIVE.

-- stall_limit: attempts allowed to end in a row without raising progress_step;
--   NULL means max_attempts (a column default cannot refer to it).
-- stalled_attempts: how many have, up to the last one ended by fail or reclaim.
ALTER TABLE jobs
    ADD COLUMN stall_limit      INTEGER,
    ADD COLUMN stalled_attempts INTEGER NOT NULL DEFAULT 0,
    ADD CONSTRAINT stall_valid CHECK (
        stall_limit >= 1
        AND stalled_attempts >= 0 AND stalled_attempts <= attempts);

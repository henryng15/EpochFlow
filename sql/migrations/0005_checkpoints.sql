-- Generation-fenced checkpoint metadata (ADR 0008). See docs/storage.md.
--
-- Existing rows satisfy the new constraint (both columns start NULL), so no
-- backfill is needed. ADD CONSTRAINT scans jobs under ACCESS EXCLUSIVE.

-- progress_step: the largest step ever committed for the job (never lowered).
-- progress_generation: the generation that last raised it.
ALTER TABLE jobs
    ADD COLUMN progress_step       BIGINT,
    ADD COLUMN progress_generation BIGINT,
    ADD CONSTRAINT progress_valid CHECK (
        (progress_step IS NULL) = (progress_generation IS NULL)
        AND progress_step >= 1 AND progress_generation >= 1);

-- One row per kept checkpoint (at most two per job): the state after `step` is
-- the blob named by `digest`. Written only for the job's current assignment.
CREATE TABLE checkpoints (
    job_id     BIGINT      NOT NULL REFERENCES jobs (job_id),
    step       BIGINT      NOT NULL CHECK (step >= 1),
    generation BIGINT      NOT NULL,
    digest     BYTEA       NOT NULL CHECK (octet_length(digest) = 32),
    size_bytes BIGINT      NOT NULL CHECK (size_bytes > 0),
    -- Time of the insert itself, not of the transaction: the invariant checker
    -- orders it against operations.created_at (I13).
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, step),
    FOREIGN KEY (job_id, generation) REFERENCES job_attempts (job_id, generation)
);

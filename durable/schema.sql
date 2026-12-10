CREATE TABLE IF NOT EXISTS workflows (
    id               TEXT PRIMARY KEY,
    name             TEXT        NOT NULL,
    input            JSONB       NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'pending',  -- pending | running | completed | failed
    result           JSONB,
    error            TEXT,
    owner            TEXT,                                    -- worker that holds the lease
    lease_expires_at TIMESTAMPTZ,
    epoch            BIGINT      NOT NULL DEFAULT 0,          -- fencing token, +1 on every claim
    strategy         TEXT        NOT NULL DEFAULT 'every_step', -- recovery strategy, see strategies.py
    created_at       TIMESTAMPTZ NOT NULL,
    started_at       TIMESTAMPTZ,                             -- first claimed
    finished_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS workflows_claimable ON workflows (created_at) WHERE status IN ('pending', 'running');

CREATE TABLE IF NOT EXISTS journal (
    workflow_id TEXT        NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    step_no     INT         NOT NULL,
    step_name   TEXT        NOT NULL,
    result      JSONB,
    error       TEXT,                                         -- set if the step failed for good
    epoch       BIGINT      NOT NULL,                         -- epoch of the worker that wrote the row
    created_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workflow_id, step_no)
);

-- One row each time a workflow is claimed while it was already running: its worker was lost.
-- The adaptive strategy reads its failure rate from here.
CREATE TABLE IF NOT EXISTS takeovers (
    workflow_id TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL,
    at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS takeovers_at ON takeovers (at);

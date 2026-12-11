-- Tideway schema (idempotent). Every change to a workflow's state is an event appended under a lock on
-- its workflows row, so a workflow's history is totally ordered and never written concurrently.

CREATE TABLE IF NOT EXISTS workflows (
  id            TEXT PRIMARY KEY,
  type          TEXT NOT NULL,
  status        TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
  input         JSONB,
  result        JSONB,
  error         JSONB,
  parent_id     TEXT REFERENCES workflows(id) ON DELETE CASCADE,
  parent_seq    INT,
  -- a workflow task is due: new events arrived that the workflow code has not seen yet
  needs_task    BOOLEAN NOT NULL DEFAULT true,
  task_after    TIMESTAMPTZ NOT NULL DEFAULT now(),
  task_failures INT NOT NULL DEFAULT 0,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  closed_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS workflows_ready ON workflows (task_after) WHERE needs_task AND status = 'running';
CREATE INDEX IF NOT EXISTS workflows_parent ON workflows (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS workflows_status ON workflows (status, created_at DESC);

CREATE TABLE IF NOT EXISTS events (
  id          BIGSERIAL PRIMARY KEY,
  workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  type        TEXT NOT NULL,
  data        JSONB NOT NULL DEFAULT '{}',
  at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS events_workflow ON events (workflow_id, id);
-- each command is scheduled once and resolved once, even with duplicate deliveries or racing workers
CREATE UNIQUE INDEX IF NOT EXISTS events_one_schedule ON events (workflow_id, ((data->>'seq')::int))
  WHERE type IN ('ActivityScheduled', 'TimerStarted', 'ChildStarted');
CREATE UNIQUE INDEX IF NOT EXISTS events_one_resolution ON events (workflow_id, ((data->>'seq')::int))
  WHERE type IN ('ActivityCompleted', 'ActivityFailed', 'TimerFired', 'ChildCompleted', 'ChildFailed');

CREATE TABLE IF NOT EXISTS activity_tasks (
  id             BIGSERIAL PRIMARY KEY,
  workflow_id    TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  seq            INT NOT NULL,
  name           TEXT NOT NULL,
  input          JSONB,
  status         TEXT NOT NULL DEFAULT 'scheduled' CHECK (status IN ('scheduled', 'running', 'completed', 'failed', 'cancelled')),
  attempt        INT NOT NULL DEFAULT 0,
  max_attempts   INT NOT NULL,
  timeout_ms     INT NOT NULL,
  backoff_ms     INT NOT NULL,
  backoff_max_ms INT NOT NULL,
  run_after      TIMESTAMPTZ NOT NULL DEFAULT now(),
  locked_until   TIMESTAMPTZ,
  locked_by      TEXT,
  last_error     JSONB,
  UNIQUE (workflow_id, seq)
);
CREATE INDEX IF NOT EXISTS activity_ready ON activity_tasks (run_after) WHERE status = 'scheduled';
CREATE INDEX IF NOT EXISTS activity_leased ON activity_tasks (locked_until) WHERE status = 'running';

CREATE TABLE IF NOT EXISTS timers (
  workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  seq         INT NOT NULL,
  fire_at     TIMESTAMPTZ NOT NULL,
  fired       BOOLEAN NOT NULL DEFAULT false,
  PRIMARY KEY (workflow_id, seq)
);
CREATE INDEX IF NOT EXISTS timers_due ON timers (fire_at) WHERE NOT fired;

-- last event a workflow task has processed: later events are new progress, earlier ones are replay
ALTER TABLE workflows ADD COLUMN IF NOT EXISTS last_event_id BIGINT;

-- continue-as-new: a workflow id runs as a chain of runs; finished runs' histories are archived here
ALTER TABLE workflows ADD COLUMN IF NOT EXISTS run_no INT NOT NULL DEFAULT 1;
-- the parent run that started a child: a child of an earlier run must not resolve into a later run's history
ALTER TABLE workflows ADD COLUMN IF NOT EXISTS parent_run INT;
CREATE TABLE IF NOT EXISTS workflow_runs (
  workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
  run_no      INT NOT NULL,
  input       JSONB,
  events      JSONB NOT NULL,
  closed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workflow_id, run_no)
);

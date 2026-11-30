CREATE TABLE workflows (
 id varchar(36) PRIMARY KEY, idempotency_key varchar(200) UNIQUE NOT NULL,
 fingerprint varchar(64) NOT NULL, name varchar(120) NOT NULL,
 status varchar(20) NOT NULL DEFAULT 'running' CHECK (status IN ('running','succeeded','failed')),
 created_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz
);
CREATE INDEX ix_workflows_status ON workflows(status);
CREATE TABLE tasks (
 id varchar(36) PRIMARY KEY, workflow_id varchar(36) NOT NULL REFERENCES workflows(id),
 name varchar(80) NOT NULL, handler varchar(40) NOT NULL, spec json NOT NULL, depends_on json NOT NULL,
 status varchar(20) NOT NULL CHECK (status IN ('blocked','queued','running','retrying','succeeded','dead','cancelled')),
 attempt integer NOT NULL DEFAULT 0, max_attempts integer NOT NULL DEFAULT 3,
 fence integer NOT NULL DEFAULT 0, worker_id varchar(100), worker_session varchar(36),
 lease_until timestamptz, available_at timestamptz NOT NULL DEFAULT now(),
 started_at timestamptz, finished_at timestamptz, duration_ms double precision,
 result json, error text, UNIQUE(workflow_id,name)
);
CREATE INDEX ix_tasks_workflow_id ON tasks(workflow_id);
CREATE INDEX ix_tasks_recovery ON tasks(status,lease_until);
CREATE INDEX ix_tasks_dispatch ON tasks(status,available_at);
CREATE TABLE outbox (task_id varchar(36) PRIMARY KEY REFERENCES tasks(id), available_at timestamptz NOT NULL);
CREATE TABLE events (
 id bigserial PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(),
 workflow_id varchar(36), task_id varchar(36), kind varchar(40) NOT NULL, detail json NOT NULL
);
CREATE INDEX ix_events_workflow_id ON events(workflow_id);
CREATE INDEX ix_events_task_id ON events(task_id);
CREATE INDEX ix_events_at ON events(at);
CREATE TABLE workers (
 id varchar(100) PRIMARY KEY, session varchar(36) NOT NULL, heartbeat_at timestamptz NOT NULL,
 started_at timestamptz NOT NULL, concurrency integer NOT NULL, status varchar(20) NOT NULL DEFAULT 'online'
);
CREATE TABLE effects (
 task_id varchar(36) PRIMARY KEY REFERENCES tasks(id), kind varchar(40) NOT NULL,
 value json NOT NULL, committed_at timestamptz NOT NULL DEFAULT now()
);

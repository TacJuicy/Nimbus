CREATE TABLE IF NOT EXISTS users (
  id uuid PRIMARY KEY,
  email text NOT NULL UNIQUE,
  password_hash text NOT NULL,
  role text NOT NULL DEFAULT 'user' CHECK (role IN ('user','admin'))
);
CREATE TABLE IF NOT EXISTS workers (
  id uuid PRIMARY KEY,
  status text NOT NULL CHECK (status IN ('IDLE','BUSY','UNHEALTHY','OFFLINE','DRAINING')),
  slots integer NOT NULL CHECK (slots > 0),
  active integer NOT NULL DEFAULT 0 CHECK (active >= 0 AND active <= slots),
  cpu double precision NOT NULL DEFAULT 0,
  memory double precision NOT NULL DEFAULT 0,
  registered_at timestamptz NOT NULL DEFAULT now(),
  last_heartbeat timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS tasks (
  id uuid PRIMARY KEY,
  user_id uuid NOT NULL REFERENCES users(id),
  idempotency_key text,
  request_hash text NOT NULL,
  name text NOT NULL,
  type text NOT NULL,
  input jsonb NOT NULL,
  priority smallint NOT NULL CHECK (priority BETWEEN 0 AND 3),
  status text NOT NULL CHECK (status IN ('PENDING','QUEUED','RUNNING','RETRYING','COMPLETED','FAILED','CANCELLED')),
  timeout_seconds integer NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 3600),
  max_retries integer NOT NULL CHECK (max_retries BETWEEN 0 AND 10),
  retry_count integer NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now(),
  available_at timestamptz NOT NULL DEFAULT now(),
  started_at timestamptz,
  completed_at timestamptz,
  worker_id uuid REFERENCES workers(id),
  attempt_id uuid,
  lease_until timestamptz,
  progress integer NOT NULL DEFAULT 0 CHECK (progress BETWEEN 0 AND 100),
  result jsonb,
  error text,
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS tasks_schedule_idx ON tasks (available_at, priority DESC) WHERE status IN ('PENDING','RETRYING');
CREATE INDEX IF NOT EXISTS tasks_owner_idx ON tasks (user_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS tasks_lease_idx ON tasks (lease_until) WHERE status = 'RUNNING';
CREATE TABLE IF NOT EXISTS task_attempts (
  id uuid PRIMARY KEY,
  task_id uuid NOT NULL REFERENCES tasks(id),
  worker_id uuid NOT NULL REFERENCES workers(id),
  started_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  outcome text,
  error text
);
CREATE INDEX IF NOT EXISTS task_attempts_task_idx ON task_attempts (task_id, started_at);
CREATE TABLE IF NOT EXISTS task_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  task_id uuid NOT NULL REFERENCES tasks(id),
  kind text NOT NULL,
  data jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS task_events_task_idx ON task_events (task_id, id);
CREATE TABLE IF NOT EXISTS outbox_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  subject text NOT NULL,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox_events (id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS scaling_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  previous_replicas integer NOT NULL,
  desired_replicas integer NOT NULL,
  reason text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

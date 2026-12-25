CREATE TABLE runs (
    id               text PRIMARY KEY DEFAULT gen_random_uuid()::text,
    num              bigserial UNIQUE,
    workflow         text NOT NULL,
    queue            text NOT NULL,
    status           text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued','running','waiting','succeeded','dead','cancelled','blocked')),
    input            json NOT NULL,
    output           json,
    error            json,
    priority         int NOT NULL DEFAULT 0 CHECK (priority BETWEEN -1000 AND 1000),
    run_at           timestamptz NOT NULL DEFAULT now(),
    sort_at          timestamptz NOT NULL,
    epoch            bigint NOT NULL DEFAULT 0,
    lease_until      timestamptz,
    worker_id        text,
    crashes          int NOT NULL DEFAULT 0,
    max_crashes      int NOT NULL,
    deadline_at      timestamptz,
    cancel_requested boolean NOT NULL DEFAULT false,
    -- set when a child result arrives while running, so that suspend does not sleep on it
    wake_pending     boolean NOT NULL DEFAULT false,
    history_len      int NOT NULL DEFAULT 0,
    idempotency_key  text,
    concurrency_key  text,
    parent_id        text,
    parent_seq       int,
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz
);

CREATE FUNCTION runs_sort_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.sort_at := NEW.run_at - NEW.priority * interval '60 seconds';
    RETURN NEW;
END $$;
CREATE TRIGGER runs_sort_at BEFORE INSERT OR UPDATE OF run_at, priority, sort_at ON runs
    FOR EACH ROW EXECUTE FUNCTION runs_sort_at();

CREATE INDEX runs_claim ON runs (queue, sort_at, num) WHERE status IN ('queued','waiting');
CREATE INDEX runs_running ON runs (queue, concurrency_key) WHERE status = 'running';
CREATE INDEX runs_lease ON runs (lease_until) WHERE status = 'running';
CREATE INDEX runs_deadline ON runs (deadline_at)
    WHERE deadline_at IS NOT NULL AND status IN ('queued','waiting','running');
CREATE UNIQUE INDEX runs_idempotency ON runs (workflow, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE events (
    id         bigserial PRIMARY KEY,
    run_id     text NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    epoch      bigint NOT NULL,
    seq        int,
    type       text NOT NULL,
    name       text NOT NULL DEFAULT '',
    data       json,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX events_run ON events (run_id, id);
CREATE INDEX events_seq ON events (run_id, seq);
CREATE INDEX events_reset ON events (run_id, id) WHERE type = 'reset';

CREATE TABLE queues (
    name                text PRIMARY KEY,
    max_running         int CHECK (max_running > 0),
    max_running_per_key int CHECK (max_running_per_key > 0),
    max_depth           int CHECK (max_depth > 0),
    starts_per_second   double precision CHECK (starts_per_second > 0),
    paused              boolean NOT NULL DEFAULT false
);

CREATE TABLE signals (
    id              bigserial PRIMARY KEY,
    run_id          text NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    name            text NOT NULL,
    payload         json NOT NULL,
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    consumed_at     timestamptz
);
CREATE INDEX signals_pending ON signals (run_id, name, id) WHERE consumed_at IS NULL;
CREATE UNIQUE INDEX signals_idempotency ON signals (run_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE schedules (
    name        text PRIMARY KEY,
    cron        text NOT NULL,
    workflow    text NOT NULL,
    input       json NOT NULL,
    queue       text NOT NULL,
    overlap     text NOT NULL CHECK (overlap IN ('skip','allow')),
    next_at     timestamptz NOT NULL,
    last_run_id text,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workers (
    id           text PRIMARY KEY,
    queue        text NOT NULL,
    workflows    text[] NOT NULL,
    last_seen_at timestamptz NOT NULL DEFAULT now()
);

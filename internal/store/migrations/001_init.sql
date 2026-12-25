CREATE TABLE runs (
    id               text PRIMARY KEY DEFAULT gen_random_uuid()::text,
    num              bigserial UNIQUE,
    workflow         text NOT NULL,
    queue            text NOT NULL,
    status           text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued','running','waiting','succeeded','dead','cancelled','blocked','continued')),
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
    cancel_reason    text CHECK (cancel_reason IN ('cancel','deadline')),
    -- at_seq of unwind_started; set once
    unwind_at        int,
    -- positions a retry of a dead run resets, as reported by finish
    failed_seqs      int[],
    next_seq         int,
    -- set when a child result arrives while running, so that suspend does not sleep on it
    wake_pending     boolean NOT NULL DEFAULT false,
    history_len      int NOT NULL DEFAULT 0,
    history_bytes    bigint NOT NULL DEFAULT 0,
    -- the events of an old continued run were removed to bound an endless chain
    events_pruned    boolean NOT NULL DEFAULT false,
    idempotency_key  text,
    concurrency_key  text,
    parent_id        text,
    parent_seq       int,
    detached         boolean NOT NULL DEFAULT false,
    -- the first run of a continue-as-new chain; null on that run itself
    first_id         text,
    -- the input the idempotency key was created with, once the key moved down a chain
    key_input        json,
    claimed_at       timestamptz,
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
CREATE INDEX runs_wake ON runs (queue, run_at) WHERE status IN ('queued','waiting');
CREATE INDEX runs_events_prune ON runs (finished_at) WHERE status = 'continued' AND NOT events_pruned;
CREATE INDEX runs_running ON runs (queue, concurrency_key) WHERE status = 'running';
CREATE INDEX runs_lease ON runs (lease_until) WHERE status = 'running';
CREATE INDEX runs_deadline ON runs (deadline_at)
    WHERE deadline_at IS NOT NULL AND status IN ('queued','waiting','running')
    AND cancel_reason IS NULL AND unwind_at IS NULL;
CREATE UNIQUE INDEX runs_idempotency ON runs (queue, workflow, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX runs_parent ON runs (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX runs_chain ON runs (first_id) WHERE first_id IS NOT NULL;
CREATE INDEX runs_worker ON runs (worker_id) WHERE status = 'running';
CREATE INDEX runs_prune ON runs (finished_at) WHERE status IN ('succeeded','cancelled','continued');

CREATE TABLE events (
    id         bigserial PRIMARY KEY,
    run_id     text NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    epoch      bigint NOT NULL,
    seq        int,
    type       text NOT NULL,
    name       text NOT NULL DEFAULT '',
    data       json,
    fp         text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX events_run ON events (run_id, id);
CREATE INDEX events_seq ON events (run_id, seq);
CREATE INDEX events_marks ON events (run_id, id) WHERE type IN ('reset','unwind_started');

-- HTTP calls without a result yet; the gateway makes them. They are deleted when
-- http_done is written.
CREATE TABLE http_calls (
    id           text PRIMARY KEY DEFAULT gen_random_uuid()::text,
    run_id       text NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    seq          int NOT NULL,
    event_id     bigint NOT NULL, -- http_requested, which holds the request
    state        text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','claimed','sending','unknown')),
    mode         text NOT NULL,
    epoch        bigint NOT NULL DEFAULT 0,
    attempt      int NOT NULL DEFAULT 0,
    max_attempts int NOT NULL,
    timeout_ms   bigint NOT NULL,
    -- an earlier attempt may have happened
    unsure       boolean NOT NULL DEFAULT false,
    run_at       timestamptz NOT NULL,
    lease_until  timestamptz,
    gateway_id   text,
    UNIQUE (run_id, seq)
);
CREATE INDEX http_calls_due ON http_calls (run_at) WHERE state = 'pending';
CREATE INDEX http_calls_lease ON http_calls (lease_until) WHERE state IN ('claimed','sending');

CREATE TABLE queues (
    name                text PRIMARY KEY,
    max_running         int CHECK (max_running > 0),
    max_running_per_key int CHECK (max_running_per_key > 0),
    max_depth           int CHECK (max_depth > 0),
    starts_per_second   double precision CHECK (starts_per_second > 0),
    paused              boolean NOT NULL DEFAULT false,
    -- start-rate token bucket
    tokens              double precision,
    tokens_at           timestamptz
);

CREATE TABLE signals (
    id              bigserial PRIMARY KEY,
    run_id          text NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    name            text NOT NULL,
    payload         json NOT NULL,
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    consumed_at     timestamptz,
    consumed_seq    int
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

CREATE TABLE reaper (
    name         text PRIMARY KEY, -- runs: the servers; calls: the gateways
    last_reap_at timestamptz,
    -- nothing is reaped before this, after a gap in the ticks
    quiet_until  timestamptz
);
INSERT INTO reaper (name) VALUES ('runs'), ('calls');

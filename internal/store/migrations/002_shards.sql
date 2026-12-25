-- One row: which database of the cluster this is.
CREATE TABLE shard (
    num     int NOT NULL,
    cluster text NOT NULL
);
INSERT INTO shard VALUES (0, gen_random_uuid()::text);

-- The ID of a run names its shard; on shard 0 it is a plain UUID.
CREATE FUNCTION new_run_id() RETURNS text LANGUAGE sql VOLATILE AS $$
    SELECT CASE WHEN num > 0 THEN 's' || num || '-' ELSE '' END || gen_random_uuid() FROM shard
$$;
ALTER TABLE runs ALTER COLUMN id SET DEFAULT new_run_id();

-- Shard 0 has a row for every queue, which says where the queue is. The other
-- shards have rows for their own queues only.
ALTER TABLE queues ADD COLUMN shard int NOT NULL DEFAULT 0;

-- Messages to other shards, deleted once delivered.
CREATE TABLE outbox (
    id         bigserial PRIMARY KEY,
    shard      int NOT NULL,  -- the receiver
    run_id     text NOT NULL, -- the sender; its messages stay in order
    kind       text NOT NULL CHECK (kind IN ('create','cancel','done')),
    data       json NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX outbox_next ON outbox (shard, id);

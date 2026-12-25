-- waiting_for holds the signal names that a waiting run still waits for. Suspend
-- sets it; whatever ends the wait clears it.
ALTER TABLE runs ADD COLUMN waiting_for text[], ADD COLUMN dismissed_at timestamptz;
ALTER TABLE schedules ADD COLUMN paused boolean NOT NULL DEFAULT false;

-- every change of status away from waiting ends all waits, whichever server makes it
CREATE FUNCTION runs_waiting_for() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.waiting_for := NULL;
    RETURN NEW;
END $$;
CREATE TRIGGER runs_waiting_for BEFORE UPDATE OF status ON runs
    FOR EACH ROW WHEN (NEW.status <> 'waiting') EXECUTE FUNCTION runs_waiting_for();

-- only a dead run stays dismissed: a retry, also by an older server, brings it back
CREATE FUNCTION runs_dismissed_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.dismissed_at := NULL;
    RETURN NEW;
END $$;
CREATE TRIGGER runs_dismissed_at BEFORE UPDATE OF status ON runs
    FOR EACH ROW WHEN (NEW.status <> 'dead') EXECUTE FUNCTION runs_dismissed_at();

-- Runs that wait now: the open signal waits of their live history with no signal
-- to consume. A run with a cancel that has not unwound yet completes no wait, and
-- positions below an unwind are never completed.
WITH waits AS (
    SELECT e.run_id, e.seq, e.name FROM runs r JOIN events e ON e.run_id = r.id
    WHERE r.status = 'waiting' AND (r.cancel_reason IS NULL OR r.unwind_at IS NOT NULL)
        AND e.type = 'signal_waiting' AND e.seq >= coalesce(r.unwind_at, 0)
        AND NOT EXISTS (SELECT 1 FROM events x WHERE x.run_id = e.run_id AND x.type = 'reset' AND x.id > e.id
            AND ((x.data->>'from_seq')::int <= e.seq
                OR e.seq IN (SELECT v::int FROM json_array_elements_text(x.data->'seqs') v)))
        AND NOT EXISTS (SELECT 1 FROM signals s
            WHERE s.run_id = e.run_id AND s.name = e.name AND s.consumed_at IS NULL)
), open AS (
    SELECT w.run_id, array_agg(DISTINCT w.name) AS names FROM waits w
    WHERE NOT EXISTS (SELECT 1 FROM events d WHERE d.run_id = w.run_id AND d.seq = w.seq
        AND d.type IN ('signal_received','signal_timeout')
        AND NOT EXISTS (SELECT 1 FROM events x WHERE x.run_id = d.run_id AND x.type = 'reset' AND x.id > d.id
            AND ((x.data->>'from_seq')::int <= d.seq
                OR d.seq IN (SELECT v::int FROM json_array_elements_text(x.data->'seqs') v))))
    GROUP BY w.run_id
)
UPDATE runs SET waiting_for = open.names FROM open WHERE runs.id = open.run_id;

-- Indexes that the plan check on 1 million runs showed to be needed.
-- dismissed runs are not counted
DROP INDEX runs_counted;
CREATE INDEX runs_counted ON runs (queue, status)
    WHERE status IN ('queued','running','waiting','blocked','dead') AND dismissed_at IS NULL;
CREATE INDEX runs_signal_waits ON runs (queue, num) WHERE waiting_for IS NOT NULL;
CREATE INDEX runs_finished ON runs (finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX runs_created ON runs (created_at);
CREATE INDEX runs_by_worker ON runs (worker_id, num) WHERE worker_id IS NOT NULL;
-- the signal list, and deleting a run, which deletes its signals
CREATE INDEX signals_run ON signals (run_id, id);

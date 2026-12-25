// Events to timeline rows, bars and claim bands. No DOM, so that node can test
// it. The matching of starts, results and claims is that of the trace export
// (internal/telemetry), so that traces and timeline agree.

const STARTS = ['step_intent', 'sleep_started', 'signal_waiting', 'child_started', 'http_requested'];
const DONE = ['step_completed', 'marker', 'sleep_done', 'signal_received', 'signal_timeout', 'child_done', 'http_done'];
const WAITS = { sleep_done: 'sleep', signal_received: 'signal', signal_timeout: 'signal', child_done: 'child' };
const OPEN_WAITS = { sleep_started: 'sleep', signal_waiting: 'signal', child_started: 'child' };
// failures after which the effect of a step may still have happened
const UNKNOWN = ['outcome_unknown', 'too_large', 'invalid_json'];
const MIN_FOLD = 1000; // ms; shorter idle time is never folded

const ms = (t) => Date.parse(t);

export function stepState(row) {
  const last = row.events[row.events.length - 1];
  if (last.type === 'step_failed' || (last.type === 'http_done' && ['not_sent', 'unknown'].includes(last.data?.outcome))) return 'failed';
  if (last.type === 'child_done' && last.data?.status !== 'succeeded') return 'failed';
  return DONE.includes(last.type) ? 'completed' : 'pending';
}

export function length(n) {
  if (n < 1000) return `${Math.round(n)} ms`;
  const s = n / 1000;
  if (s < 120) return `${s.toFixed(1)} s`;
  if (s < 7200) return `${Math.floor(s / 60)} min`;
  return s < 172800 ? `${Math.floor(s / 3600)} h` : `${Math.floor(s / 86400)} d`;
}

// build returns the rows in the order of their first event: one for each
// run-level event and one for each position, or for each time a position ran
// if a reset came between.
export function build(run, events) {
  const rows = [];
  const claims = [];
  const byEpoch = new Map();
  const live = new Map(); // position -> row
  const old = new Map(); // position -> superseded rows that nothing replaced yet
  let unwind = null;
  for (const e of events) {
    const at = ms(e.created_at);
    if (e.type === 'run_claimed') {
      const claim = { epoch: e.epoch, worker: e.data?.worker_id || '', from: at, to: at, crashed: false, approximate: true };
      claims.push(claim);
      byEpoch.set(e.epoch, claim);
    }
    const claim = byEpoch.get(e.epoch);
    if (claim) {
      // a suspend writes no event, so the last one of the claim ends it
      if (at >= claim.to) {
        claim.to = at;
        claim.approximate = e.type !== 'run_finished' && e.type !== 'run_released';
      }
      claim.crashed ||= e.type === 'run_crashed';
    }
    if (e.type === 'reset') {
      for (const [seq, row] of live) {
        if (e.data.seqs?.includes(seq) || (e.data.from_seq != null && seq >= e.data.from_seq)) {
          row.superseded = true;
          live.delete(seq);
          old.set(seq, [...(old.get(seq) || []), row]);
        }
      }
    }
    if (e.type === 'unwind_started') unwind = e;
    if (e.seq == null) {
      rows.push({ id: e.id, seq: null, name: e.type.replaceAll('_', ' '), events: [e], segments: [] });
    } else if (live.has(e.seq)) {
      live.get(e.seq).events.push(e);
    } else {
      const row = {
        id: e.id, seq: e.seq, name: e.name || e.type, events: [e], segments: [], superseded: false,
        replaced: old.get(e.seq) || [], undo: !!unwind && e.seq >= unwind.data.at_seq, undoes: null, undoneBy: [],
      };
      old.delete(e.seq);
      live.set(e.seq, row);
      rows.push(row);
    }
  }
  // a superseded row that was replaced is shown under its replacement only
  const hidden = new Set(rows.flatMap((r) => r.replaced || []));
  const shown = rows.filter((r) => !hidden.has(r));

  const claimFrom = run?.created_at ? ms(run.created_at) : null;
  let waitingSince = claimFrom;
  let waitingRow = shown.find((r) => r.events[0].type === 'run_created');
  for (const row of rows) {
    if (row.seq != null) {
      row.state = stepState(row);
      row.segments = segments(row, byEpoch);
      continue;
    }
    const [e] = row.events;
    row.claim = e.type === 'run_claimed' ? byEpoch.get(e.epoch) : null;
    if (e.type === 'run_crashed' || e.type === 'run_released') {
      waitingSince = ms(e.created_at);
      waitingRow = row;
    } else if (row.claim && waitingRow) {
      waitingRow.segments.push({ kind: 'queue', from: waitingSince ?? row.claim.from, to: row.claim.from });
      waitingRow = null;
    }
  }
  link(shown, unwind);

  const times = events.map((e) => ms(e.created_at));
  if (claimFrom != null) times.push(claimFrom);
  for (const row of rows) for (const s of row.segments) times.push(s.from, s.to);
  return { rows: shown, claims, times };
}

// segments are the bars of one position.
function segments(row, byEpoch) {
  const out = [];
  const attempt = row.undo ? 'undo' : 'attempt';
  let cursor = null; // where the next bar begins
  let claim = null; // of the event at the cursor
  // same: both ends lie in one claim, so the bar is work and never folded
  const bar = (kind, to, e) => {
    const from = Math.min(cursor ?? to, to);
    out.push({ kind, from, to, same: claim != null && claim === byEpoch.get(e.epoch) });
    cursor = to;
    claim = byEpoch.get(e.epoch);
  };
  // the time between a retry or a wake and the claim that took the run again
  const queued = (e) => {
    const next = byEpoch.get(e.epoch);
    // after a crash there is no retry: the one bar goes across, as in the trace
    if (out[out.length - 1]?.kind === 'retry' && next && next !== claim && next.from > cursor && next.from <= ms(e.created_at)) {
      bar('queue', next.from, e);
    }
  };
  for (const e of row.events) {
    const at = ms(e.created_at);
    const retry = e.data?.retry_at ? ms(e.data.retry_at) : null;
    if (STARTS.includes(e.type)) {
      if (cursor == null) {
        cursor = at;
        claim = byEpoch.get(e.epoch);
      }
    } else if (e.type === 'step_attempt_failed' || e.type === 'step_completed' || e.type === 'step_failed') {
      queued(e);
      bar(attempt, at, e);
    } else if (e.type === 'http_sending') {
      bar('queue', at, e);
    } else if (e.type === 'http_retry' || e.type === 'http_unknown' || e.type === 'http_done') {
      bar('gateway', at, e);
    } else if (WAITS[e.type]) {
      const wake = row.events[0].data?.wake_at;
      if (e.type === 'sleep_done' && wake && ms(wake) < at) bar('sleep', ms(wake), e);
      bar(out.length ? 'queue' : WAITS[e.type], at, e);
    } else if (e.type === 'marker') {
      bar(attempt, at, e);
    }
    if (retry != null && (e.type === 'step_attempt_failed' || e.type === 'http_retry')) bar('retry', retry, e);
  }
  const last = row.events[row.events.length - 1];
  const kind = OPEN_WAITS[last.type];
  if (kind && !row.superseded) {
    const wake = last.data?.wake_at;
    bar(kind, wake ? ms(wake) : cursor, last);
    out[out.length - 1].open = true;
  }
  return out;
}

// link joins each compensation to its step. No event names the step, but undos
// run newest first and carry its name; the attempts of one undo share an fp.
function link(rows, unwind) {
  if (!unwind) return;
  const known = (row) => {
    const last = row.events[row.events.length - 1];
    if (last.type === 'http_done') return last.data?.outcome === 'not_sent';
    return last.type === 'step_failed' && !UNKNOWN.includes(last.data?.error?.code) &&
      !row.events.some((e) => e.data?.error?.code === 'outcome_unknown');
  };
  const steps = new Map(); // name -> compensated steps, newest last
  for (const row of rows) {
    if (row.seq != null && !row.undo && row.events.some((e) => e.data?.undo === true) && !known(row)) {
      steps.set(row.name, [...(steps.get(row.name) || []), row]);
    }
  }
  const byFP = new Map();
  const current = new Map(); // name -> the step being undone
  for (const row of rows) {
    if (!row.undo) continue;
    const [first] = row.events;
    let step = current.get(row.name);
    if (first.type !== 'sleep_started') {
      step = byFP.get(first.fp) || steps.get(row.name)?.pop();
      byFP.set(first.fp, step);
      current.set(row.name, step);
    }
    if (step) {
      row.undoes = step;
      step.undoneBy.push(row);
    }
  }
}

// scale maps a time to 0..1. Idle time longer than all the shorter gaps together
// is folded to a small fixed width, so that a long sleep does not shrink every
// step to nothing.
export function scale(t) {
  const times = [...new Set(t.times)].sort((a, b) => a - b);
  const work = [];
  for (const row of t.rows) {
    for (const r of [row, ...(row.replaced || [])]) {
      for (const s of r.segments) if (s.same && ['attempt', 'undo', 'gateway'].includes(s.kind)) work.push(s);
    }
  }
  work.sort((a, b) => a.from - b.from);
  const gaps = [];
  for (let i = 1, w = 0, until = -Infinity; i < times.length; i++) {
    const from = times[i - 1];
    for (; w < work.length && work[w].from <= from; w++) until = Math.max(until, work[w].to);
    gaps.push({ from, to: times[i], ms: times[i] - from, idle: until < times[i] });
  }
  let kept = 0;
  for (const g of [...gaps].sort((a, b) => a.ms - b.ms)) {
    g.folded = g.idle && g.ms > Math.max(MIN_FOLD, kept);
    if (!g.folded) kept += g.ms;
  }
  const count = gaps.filter((g) => g.folded).length;
  const foldWidth = kept ? kept * Math.min(0.08, 0.4 / count) : 1;
  const total = kept + count * foldWidth || 1;
  const at = [0];
  for (const g of gaps) at.push(at[at.length - 1] + (g.folded ? foldWidth : g.ms) / total);
  const x = (time) => {
    let low = 0;
    let high = times.length - 1;
    while (low < high) {
      const mid = (low + high + 1) >> 1;
      if (times[mid] <= time) low = mid;
      else high = mid - 1;
    }
    const gap = gaps[low];
    return gap ? at[low] + (at[low + 1] - at[low]) * Math.min(1, Math.max(0, time - gap.from) / gap.ms) : at[low] || 0;
  };
  return { x, folds: gaps.flatMap((g, i) => (g.folded ? [{ ms: g.ms, x0: at[i], x1: at[i + 1] }] : [])) };
}

// pick returns at most limit rows, failures first and then the latest, in their
// own order.
export function pick(rows, limit) {
  if (rows.length <= limit) return rows;
  const take = new Set();
  const failed = (r) => r.state === 'failed' || r.events[0].type === 'run_crashed';
  for (let i = rows.length - 1; i >= 0 && take.size < limit; i--) if (failed(rows[i])) take.add(rows[i]);
  for (let i = rows.length - 1; i >= 0 && take.size < limit; i--) take.add(rows[i]);
  return rows.filter((r) => take.has(r));
}

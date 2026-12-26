// The timeline without a browser: node --test internal/server/webtest/*.test.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

import { build, length, pick, scale } from '../web/timeline.js';

const read = (file) => JSON.parse(readFileSync(new URL(file, import.meta.url), 'utf8'));
// recorded from a real server, with real workers: one was killed inside a step
const recorded = read('testdata/histories.json');
const timeline = (name) => build(recorded[name].run, recorded[name].events);
const row = (t, name, nth = 0) => t.rows.filter((r) => r.seq != null && r.name === name)[nth];
const kinds = (r) => r.segments.map((s) => s.kind);

// check holds for every history.
function check(t) {
  const { x, folds } = scale(t);
  for (const r of t.rows) {
    for (const s of r.segments) {
      assert.ok(s.from <= s.to, `${r.name}: ${s.kind} ends before it starts`);
      assert.ok(x(s.from) >= 0 && x(s.from) <= x(s.to) && x(s.to) <= 1 + 1e-9, `${r.name}: ${s.kind} off the chart`);
    }
  }
  for (const f of folds) assert.ok(f.x1 > f.x0 && f.ms > 1000);
}

test('the conformance histories', () => {
  let n = 0;
  for (const c of read('../../../testdata/conformance/histories.json')) {
    // what a worker sends, given the fields the server adds
    const events = [...c.task.events, ...c.want.flatMap(([what, body]) => (what === 'events' ? body.events : []))]
      .map((e, i) => ({ epoch: 1, seq: null, data: {}, ...e, id: i + 1, created_at: new Date(1e12 + i * 10).toISOString() }));
    const t = build(null, events);
    check(t);
    const positions = new Set(events.filter((e) => e.seq != null).map((e) => e.seq));
    const rows = t.rows.filter((r) => r.seq != null);
    assert.equal(rows.length, positions.size, c.name);
    n += rows.length;
  }
  assert.ok(n > 0);
});

test('every recorded history', () => {
  for (const name of Object.keys(recorded)) check(timeline(name));
});

test('a crash is a break between two claims', () => {
  const t = timeline('crash');
  assert.deepEqual(t.claims.map((c) => [c.worker, c.crashed, c.approximate]),
    [['worker-a', true, true], ['worker-b', false, false]]);
  assert.ok(t.claims[0].to < t.claims[1].from);
  assert.deepEqual(kinds(t.rows.find((r) => r.name === 'run crashed')), ['queue']);
  // as in the trace: one span from the intent to the result, across the crash
  assert.deepEqual(kinds(row(t, 'charge')), ['attempt']);
  const [charge] = row(t, 'charge').segments;
  assert.equal(charge.from, Date.parse(row(t, 'charge').events[0].created_at));
  assert.equal(charge.same, false);
  const { x, folds } = scale(t);
  assert.ok(folds.some((f) => f.ms > 30000), 'the wait for the lease is folded');
  assert.ok(x(t.claims[0].to) < 1);
});

test('retries have attempts and delays', () => {
  const t = timeline('retries');
  assert.deepEqual(kinds(row(t, 'flaky')).filter((k) => k !== 'queue'), ['attempt', 'retry', 'attempt', 'retry', 'attempt']);
  assert.equal(row(t, 'flaky').state, 'completed');
});

test('a long sleep is folded and steps stay visible', () => {
  const t = timeline('longsleep');
  assert.deepEqual(kinds(row(t, 'sleep')), ['sleep', 'queue']);
  const { x, folds } = scale(t);
  assert.ok(folds.some((f) => f.ms > 5000));
  const [after] = row(t, 'after').segments;
  assert.ok(x(after.to) - x(after.from) > 0.05);
  // a read-only result has no intent, so it is a point, as in the trace
  const [look] = row(t, 'look').segments;
  assert.equal(look.from, look.to);
});

test('each undo is linked to its step', () => {
  const t = timeline('unwind');
  const undos = t.rows.filter((r) => r.undo);
  assert.deepEqual(undos.map((r) => [r.name, r.undoes.seq]), [['charge', 1], ['reserve', 0]]);
  assert.deepEqual(row(t, 'charge').undoneBy, [undos[0]]);
  assert.deepEqual(kinds(undos[0]), ['undo']);
});

test('a reset folds the old step under the new one', () => {
  const t = timeline('reset');
  const rows = t.rows.filter((r) => r.seq != null);
  assert.deepEqual(rows.map((r) => r.name), ['load', 'publish']);
  const publish = row(t, 'publish');
  assert.equal(publish.state, 'completed');
  assert.deepEqual(publish.replaced.map((r) => [r.superseded, r.state]), [[true, 'failed']]);
});

test('an HTTP call waits for the gateway, and a child run is one bar', () => {
  assert.deepEqual(kinds(row(timeline('http'), 'notify')), ['queue', 'gateway']);
  assert.deepEqual(kinds(row(timeline('parent'), 'kid')), ['child']);
});

test('lengths', () => {
  assert.deepEqual([5, 1500, 600000, 3 * 86400000].map(length), ['5 ms', '1.5 s', '10 min', '3 d']);
});

test('10,000 events', () => {
  let id = 0;
  let time = 1e12;
  const event = (seq, type, data = {}) => ({
    id: ++id, epoch: 1, seq, type, name: 'step', data, created_at: new Date((time += 5)).toISOString(),
  });
  const events = [event(null, 'run_claimed', { worker_id: 'w' })];
  for (let seq = 0; events.length < 9999; seq++) {
    events.push(event(seq, 'step_intent'), event(seq, seq % 1000 ? 'step_completed' : 'step_failed'));
    if (seq % 500 === 0) time += 86400000;
  }
  const began = performance.now();
  const t = build(null, events);
  check(t);
  const shown = pick(t.rows, 500);
  assert.ok(performance.now() - began < 5000, 'the layout is not linear');
  assert.equal(shown.length, 500);
  assert.equal(shown.filter((r) => r.state === 'failed').length, 5); // every failure, also the oldest
  assert.equal(shown.at(-1), t.rows.at(-1));
  assert.ok(shown.every((r, i) => i === 0 || r.id > shown[i - 1].id));
  assert.equal(scale(t).folds.length, 10);
});

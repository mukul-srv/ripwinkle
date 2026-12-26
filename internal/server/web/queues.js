// The limits of each queue, with what is on it now.

import { api, canWrite, rounded } from './api.js';
import {
  act, alive, app, command, h, heading, icon, loading, main, panel, say, serial, startCommand, sync,
} from './dom.js';
import { facts, pips, queueNumbers, queueState } from './overview.js';

const LIMITS = [['max_running', 'Max running'], ['max_running_per_key', 'Max running per key'],
  ['max_depth', 'Max depth'], ['starts_per_second', 'Starts per second']];

function queueForm(name) {
  const here = alive();
  const inputs = LIMITS.map(([field, label]) => [field, label, h('input', {
    type: 'number', min: field === 'starts_per_second' ? '0' : '1', step: field === 'starts_per_second' ? 'any' : '1',
    placeholder: 'no limit', readonly: !canWrite(),
  })]);
  const paused = h('input', { type: 'checkbox', disabled: !canWrite() });
  const state = { dirty: false };
  // defaultValue is what the server had: what differs from it was changed here
  state.fill = (q) => {
    for (const [field, , el] of inputs) {
      // a number past 2^53 arrives as JSON.rawJSON, which has no toString
      const value = String(q[field]?.rawJSON ?? q[field] ?? '');
      if (el.value !== value) el.value = value;
      el.defaultValue = value;
    }
    paused.checked = paused.defaultChecked = q.paused;
  };
  const big = h('div', {});
  const now = h('div', {});
  const mark = h('span', {});
  // q is the server's configuration; overview is null when it cannot be read
  state.draw = (q, overview) => {
    const health = overview?.queues.find((o) => o.queue === name);
    sync(now, [['now', JSON.stringify(health || null), () => queueNumbers(name, health)]]);
    const { tone, word, running, limit, max } = overview ? queueState(name, q, health, overview.unserved)
      : q.paused ? { tone: 'paused', word: 'paused' } : { tone: 'idle', word: 'counts unavailable' };
    sync(big, overview ? [['big', JSON.stringify([running, String(limit), health || null]), () => h('div', { class: 'stack' },
      h('p', { class: 'big' }, h('b', { class: 'num' }, String(running)), max == null ? ' running' : ` of ${limit} running`),
      max != null && pips(running, max),
      h('div', { class: 'facts3' }, health && facts(health)))]] : []);
    state.el.className = `tk filled ${tone}`;
    if (mark.textContent !== word) mark.replaceChildren(icon(tone), word);
  };
  state.el = h('form', {
    class: 'tk filled ok',
    'aria-label': 'Limits of queue ' + name,
    oninput: () => { state.dirty = true; },
    onsubmit: (e) => {
      e.preventDefault();
      void act(e.submitter || paused, async () => {
        // the whole configuration is replaced: what was not changed here keeps
        // its value on the server now
        const answer = await api('/v1/queues');
        if (rounded.has(answer)) throw new Error('A limit is too large for this browser to keep exact. Use the API to change it.');
        const fresh = answer.queues.find((q) => q.name === name) || {};
        const body = { paused: paused.checked === paused.defaultChecked ? fresh.paused : paused.checked };
        for (const [field, , el] of inputs) {
          const value = el.value === el.defaultValue ? fresh[field] : el.value === '' ? null : Number(el.value);
          if (el.value !== el.defaultValue && value > Number.MAX_SAFE_INTEGER) throw new Error('That limit is too large to keep exact.');
          if (value != null) body[field] = value;
        }
        await api('/v1/queues/' + encodeURIComponent(name), 'PUT', JSON.stringify(body));
        state.dirty = false;
        if (here()) say(`Saved ${name}.`);
      });
    },
  }, h('h2', {}, name, mark), big,
  h('details', { 'data-key': 'limits ' + name }, h('summary', {}, 'Limits and counts'), now,
    h('div', { class: 'limits' }, inputs.map(([, label, el]) => h('label', {}, label, el))),
    h('div', { class: 'row' }, h('label', { class: 'check' }, paused, 'Paused'), canWrite() && h('button', {}, 'Save'))));
  return state;
}

export function queuesPage() {
  const here = alive();
  const box = panel('Queues', { class: 'grid queues', 'data-rows': ':scope > .tk' }, loading());
  const forms = new Map(); // by queue; a form someone is editing is not overwritten
  main.replaceChildren(h('div', { class: 'pagehead' }, heading('Queues')), box, h('p', { class: 'more' }));
  return {
    refresh: serial(async () => {
      const [{ queues }, overview] = await Promise.all([api('/v1/queues'),
        // the limits stay editable when the counts cannot be read, as with a shard down
        api('/v1/overview').catch(() => null)]);
      if (!here()) return;
      if (overview) app.count(overview);
      if (!queues.length) {
        forms.clear();
        return box.replaceChildren(h('div', { class: 'sheet' }, h('p', {}, 'No queues yet. A queue appears when a run is started on it:'),
          command(startCommand())));
      }
      if (!forms.size) box.replaceChildren();
      for (const q of queues) {
        let form = forms.get(q.name);
        if (!form) {
          form = queueForm(q.name);
          forms.set(q.name, form);
          box.append(form.el);
        }
        if (!form.dirty) form.fill(q);
        form.draw(q, overview);
      }
    }),
  };
}

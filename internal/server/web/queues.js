// The limits of each queue.

import { api, canWrite } from './api.js';
import { act, alive, command, h, heading, loading, main, say, serial, startCommand } from './dom.js';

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
  state.fill = (q) => {
    for (const [field, , el] of inputs) el.value = q[field] ?? '';
    paused.checked = q.paused;
  };
  state.el = h('form', {
    'aria-label': 'Limits of queue ' + name,
    oninput: () => { state.dirty = true; },
    onsubmit: (e) => {
      e.preventDefault();
      const body = { paused: paused.checked };
      for (const [field, , el] of inputs) if (el.value !== '') body[field] = Number(el.value);
      void act(e.submitter || paused, async () => {
        await api('/v1/queues/' + encodeURIComponent(name), 'PUT', JSON.stringify(body));
        state.dirty = false;
        if (here()) say(`Saved ${name}.`);
      });
    },
  }, h('h2', {}, name),
  h('div', { class: 'row' }, inputs.map(([, label, el]) => h('label', {}, label, el))),
  h('div', { class: 'row' }, h('label', { class: 'check' }, paused, 'Paused'), canWrite() && h('button', {}, 'Save')));
  return state;
}

export function queuesPage() {
  const here = alive();
  const box = h('div', {}, loading());
  const forms = new Map(); // by queue; a form someone is editing is not overwritten
  main.replaceChildren(heading('Queues'), box);
  return {
    refresh: serial(async () => {
      const { queues } = await api('/v1/queues');
      if (!here()) return;
      if (!queues.length) {
        forms.clear();
        return box.replaceChildren(h('p', {}, 'No queues yet. A queue appears when a run is started on it:'), command(startCommand()));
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
      }
    }),
  };
}

// The workers: who asks for work, and what they hold.

import { api } from './api.js';
import {
  alive, command, duration, h, heading, icon, live, loading, main, panel, refreshLive, serial, sync,
} from './dom.js';

const GONE = 60000; // ms without a request; an idle worker asks at least every 30 s

function card(w) {
  const [tone, word] = w.seen_ms_ago >= GONE ? ['paused', 'gone'] : w.running ? ['running', 'busy'] : ['ok', 'idle'];
  return h('li', { class: `tk filled ${tone}` },
    h('div', {}, h('a', { href: '#/runs?' + new URLSearchParams({ worker: w.id }), 'data-key': 'worker ' + w.id }, w.id)),
    h('div', {}, icon(tone), word),
    h('p', { class: 'big' }, h('b', { class: 'num' }, String(w.running)), ' running'),
    h('div', { class: 'muted' }, `queue ${w.queue} · seen `, live(w.id, duration(w.seen_ms_ago)), ' ago'),
    h('details', { 'data-key': 'flows ' + w.id },
      h('summary', {}, `${w.workflows.length} ${w.workflows.length === 1 ? 'workflow' : 'workflows'}`),
      h('p', {}, w.workflows.join(', '))));
}

export function workersPage() {
  const here = alive();
  const box = panel('Workers', { class: 'grid', 'data-rows': 'li, :scope > details > summary' }, loading());
  main.replaceChildren(h('div', { class: 'pagehead' }, heading('Workers')), box, h('p', { class: 'more' }));
  const workerCommand = () => `RIPWINKLE_URL=${location.origin} ` +
    `${sessionStorage.getItem('token') ? 'RIPWINKLE_TOKEN=$TOKEN ' : ''}RIPWINKLE_DSN=$DATABASE go run ./examples/order "1 Main St"`;
  return {
    refresh: serial(async () => {
      const { workers } = await api('/v1/workers');
      if (!here()) return;
      workers.sort((a, b) => b.running - a.running || a.id.localeCompare(b.id));
      const active = workers.filter((w) => w.seen_ms_ago < GONE);
      const gone = workers.filter((w) => w.seen_ms_ago >= GONE);
      const list = (of) => h('ul', { class: 'grid' }, of.map(card));
      // the time since a request passes without a new card
      const same = (of) => JSON.stringify(of.map((w) => ({ ...w, seen_ms_ago: 0 })));
      sync(box, [
        !active.length && ['empty', '', () => h('div', { class: 'sheet' },
          h('p', {}, 'No worker was seen in the last 60 s. Start one, for example the order example of the repository:'),
          command(workerCommand()))],
        active.length > 0 && ['active', same(active), () => list(active)],
        gone.length > 0 && ['gone', same(gone), () => h('details', { 'data-key': 'gone' },
          h('summary', {}, `Not seen for 60 s (${gone.length})`), list(gone))],
      ]);
      refreshLive(box, new Map(workers.map((w) => [w.id, duration(w.seen_ms_ago)])));
    }),
  };
}

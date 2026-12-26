// The timeline on the run page: a chart, and the same rows as a list. What is
// drawn is decided in timeline.js. The chart is for the eye and the mouse; the
// list has the same data for the keyboard and screen readers.

import { api, runPath } from './api.js';
import { badge, h, payload, pretty, runHash, runLink, sync, when } from './dom.js';
import { enter, moves, unfold } from './motion.js';
import { build, length, pick, scale } from './timeline.js';

const PAGE = 500; // rows
const ROW = 24;
const HEAD = 34; // of the chart, for worker names and fold lengths
const KINDS = {
  queue: 'queue wait', attempt: 'attempt', retry: 'retry delay', sleep: 'sleep', signal: 'signal wait',
  gateway: 'gateway call', child: 'child run', undo: 'compensation',
};

function svg(tag, attrs = {}, ...children) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [name, value] of Object.entries(attrs)) {
    if (name.startsWith('on')) el.addEventListener(name.slice(2), value);
    else el.setAttribute(name, value);
  }
  el.append(...children.filter(Boolean));
  return el;
}

const percent = (n) => `${(n * 100).toFixed(3)}%`;
const title = (text) => svg('title', {}, document.createTextNode(text));
const text = (value, attrs) => svg('text', attrs, document.createTextNode(value));
const label = (row) => (row.seq == null ? row.name : `${row.seq}. ${row.name}`);
// an attempt that a retry delay follows, or that ended its step badly, failed
const failed = (row, i) => ['attempt', 'undo', 'gateway'].includes(row.segments[i].kind) &&
  (row.segments[i + 1]?.kind === 'retry' || (i === row.segments.length - 1 && row.state === 'failed'));

function chart(t, rows, select) {
  const { x, folds } = scale(t);
  const drawn = rows.filter((r) => r.segments.length);
  // a phone gives the names more room, and a crashed claim two lines
  const narrow = matchMedia('(max-width: 600px)').matches;
  const head = narrow && t.claims.some((c) => c.crashed) ? HEAD + 14 : HEAD;
  const height = head + drawn.length * ROW;
  const span = (from, to, min) => ({ x: percent(from), width: percent(Math.max(to - from, min)) });
  const names = svg('svg', { width: narrow ? '35%' : '24%', height });
  const plot = svg('svg', { x: narrow ? '36%' : '25%', width: narrow ? '63%' : '74%', height, class: 'plot' });
  for (const [i, claim] of t.claims.entries()) {
    const from = x(claim.from);
    const to = x(claim.to);
    const dx = 6;
    plot.append(svg('g', { class: 'claim' + (claim.crashed ? ' crashed' : '') },
      svg('rect', { ...span(from, to, 0.004), y: 12, height: height - 12, class: i % 2 ? 'band odd' : 'band' },
        title(`${claim.worker}, epoch ${claim.epoch}${claim.crashed ? ', crashed' : ''}${claim.approximate ? ', end is approximate' : ''}`)),
      svg('line', { x1: percent(to), x2: percent(to), y1: 12, y2: height, class: claim.approximate ? 'edge approximate' : 'edge' }),
      text(claim.crashed && !narrow ? `\u2715 ${claim.worker} (crashed)` : claim.worker, {
        x: percent(from), dx, y: 26, class: 'worker', 'data-from': from,
        'data-to': i + 1 < t.claims.length ? x(t.claims[i + 1].from) : 1,
      }),
      claim.crashed && narrow && text('\u2715 crashed', { x: percent(from), dx, y: 40 })));
  }
  for (const fold of folds) {
    plot.append(svg('g', { class: 'fold' },
      svg('rect', { ...span(fold.x0, fold.x1, 0), y: 12, height: height - 12 }, title(`${length(fold.ms)} idle, folded`)),
      text(length(fold.ms), { x: percent((fold.x0 + fold.x1) / 2), y: 10, 'text-anchor': 'middle' })));
  }
  let unwinding = false;
  drawn.forEach((row, n) => {
    const y = head + n * ROW;
    if (row.undo && !unwinding) {
      unwinding = true;
      plot.append(svg('line', { x1: '0', x2: '100%', y1: y, y2: y, class: 'unwind' }));
      names.append(svg('line', { x1: '0', x2: '100%', y1: y, y2: y, class: 'unwind' }));
    }
    const pickRow = () => select(row.id);
    names.append(svg('g', { class: 'pick', onclick: pickRow },
      text((row.undo ? 'undo ' : '') + label(row), { x: 0, y: y + 17 })));
    row.segments.forEach((s, i) => {
      const bar = svg('rect', {
        ...span(x(s.from), x(s.to), 0.008), y: y + 3, height: ROW - 6, rx: 7,
        class: `bar ${s.kind}${failed(row, i) ? ' failed' : ''}${s.open ? ' open' : ''}`,
      }, title(`${label(row)}: ${KINDS[s.kind]} ${s.open ? 'not over yet' : length(s.to - s.from)}`));
      const child = s.kind === 'child' && row.events[0].data?.child_run_id;
      // not focusable: the list has the same link
      plot.append(child ? svg('a', { href: runHash(child), tabindex: '-1' }, bar)
        : svg('g', { class: 'pick', onclick: pickRow }, bar));
    });
  });
  const el = h('div', { class: 'chart', 'aria-hidden': 'true' }, svg('svg', { width: '100%', height }, names, plot));
  // a chart that was replaced gets one more notice, for its size of zero
  new ResizeObserver((_, observer) => (el.isConnected ? fit(plot) : observer.disconnect())).observe(el);
  return el;
}

// fit cuts a worker name that is longer than the room up to the next claim; the
// last one first moves left, if the name before it leaves the space. The list
// below and the title of the band have it whole.
function fit(plot) {
  // not the bounding box: WebKit takes the names that stick out into it
  const width = plot.width.baseVal.value;
  if (!width) return;
  let end = 0; // of the name before
  for (const el of plot.querySelectorAll('text.worker')) {
    el.ripwinkleName ??= el.textContent;
    el.textContent = el.ripwinkleName;
    el.setAttribute('x', percent(Number(el.dataset.from)));
    el.setAttribute('dx', 6);
    el.removeAttribute('text-anchor');
    const room = (el.dataset.to - el.dataset.from) * width - 10;
    const full = el.getComputedTextLength();
    if (el.dataset.to === '1' && full > room && width - full - 4 >= end) {
      el.setAttribute('x', '100%');
      el.setAttribute('dx', -4);
      el.setAttribute('text-anchor', 'end');
      continue;
    }
    for (let n = el.ripwinkleName.length - 1; n > 0 && el.getComputedTextLength() > room; n--) {
      el.textContent = el.ripwinkleName.slice(0, n) + '\u2026';
    }
    end = el.dataset.from * width + 12 + el.getComputedTextLength();
  }
}

// legend names the colours of the chart. It stays in sight while the chart scrolls.
export const legend = () => h('div', { class: 'row muted legend', 'aria-hidden': 'true', hidden: true },
  Object.entries(KINDS).map(([kind, name]) => h('span', { 'data-kind': kind },
    svg('svg', { width: 10, height: 10, class: 'plot' }, svg('rect', { width: 10, height: 10, class: 'bar ' + kind })), ' ' + name)));

// events shows the events of a row. A value that the server left out of the
// list, being large, is fetched when the row is opened.
function events(runID, key, name, list) {
  const pre = h('pre', { tabindex: '0' });
  const note = h('p', { class: 'muted', role: 'status' });
  let full = null;
  const copy = navigator.clipboard && h('button', {
    type: 'button', 'data-key': 'copy ' + key, disabled: true,
    onclick: () => {
      void navigator.clipboard.writeText(JSON.stringify(full, null, 2))
        .then(() => { note.textContent = 'Copied.'; }, () => { note.textContent = 'The browser refused to copy.'; });
    },
  }, 'Copy');
  return h('details', {
    'data-key': key,
    ontoggle: async (e) => {
      if (!e.target.open || full) return;
      try {
        full = await Promise.all(list.map(async (ev) => (ev.omitted
          ? (await api(runPath(runID, `/events?after=${ev.id - 1}&limit=1`))).events[0] ?? ev : ev)));
      } catch (err) {
        note.textContent = `Cannot load: ${err.message}. Close and open to try again.`;
        return;
      }
      const shown = full.map(({ type, epoch, data, created_at }) => ({ type, epoch, created_at, data }));
      pre.textContent = pretty(shown);
      full = shown;
      if (copy) copy.disabled = false;
    },
  }, h('summary', {}, name), pre, copy, note);
}

function runRow(runID, row) {
  const [e] = row.events;
  const { claim } = row;
  const wait = row.segments[0];
  return h('li', { class: 'event' }, h('details', { 'data-key': 'run row ' + e.id },
    h('summary', {}, row.name),
    h('div', { class: 'muted' }, when(e.created_at)),
    claim && h('div', { class: 'muted' }, `${claim.worker}, last event ${when(claim.to)}` +
      (claim.approximate ? ' (approximate end)' : '') + (claim.crashed ? ', crashed' : '')),
    wait && h('div', { class: 'muted' }, `queue wait ${length(wait.to - wait.from)}`),
    (e.data != null || e.omitted) && events(runID, 'event ' + e.id, 'Data', row.events)));
}

const spent = ({ segments }) => (segments.length ? segments[segments.length - 1].to - segments[0].from : 0);

// meter is the time of a step against the longest one; paint sets its width.
const meter = (ms, state) => svg('svg', { class: 'dur ' + state, 'aria-hidden': 'true', 'data-ms': ms },
  svg('rect', { height: '100%', rx: 3 }));

function stepRow(runID, row, forkFrom, select) {
  const [first] = row.events;
  const last = row.events[row.events.length - 1];
  const segments = row.segments;
  const total = spent(row);
  const tries = segments.filter((s) => ['attempt', 'undo', 'gateway'].includes(s.kind)).length;
  const child = row.events.find((e) => e.data?.child_run_id)?.data.child_run_id;
  const note = [tries > 1 ? `${tries} attempts` : '',
    row.undo ? 'compensation' : '', row.superseded ? 'superseded by a retry' : ''].filter(Boolean).join(' · ');
  const other = (name, to) => h('button', { type: 'button', 'data-key': `go ${row.id} ${to.id}`, onclick: () => select(to.id) },
    `${name} ${label(to)}`);
  return h('li', { class: row.superseded && 'superseded' },
    h('details', { 'data-key': 'row ' + row.id },
      h('summary', {}, h('strong', {}, label(row)), ' ', badge(row.state), ' ',
        total > 0 && h('b', { class: 'time' }, length(total)), ' ',
        note && h('span', { class: 'muted note' }, note),
        total > 0 && meter(total, row.state)),
      h('div', { class: 'muted' }, `${last.type.replaceAll('_', ' ')} · ${when(first.created_at)}`),
      segments.length > 0 && h('ul', {}, segments.map((s, i) => h('li', {},
        `${KINDS[s.kind]}: ${s.open ? 'not over yet' : length(s.to - s.from)}${failed(row, i) ? ', failed' : ''}`))),
      child && h('div', {}, 'Child ', runLink(child)),
      h('div', { class: 'row' }, row.undoes && other('Undoes', row.undoes), row.undoneBy.map((u) => other('Undone by', u))),
      events(runID, 'event ' + first.id, `Events (${row.events.length})`, row.events),
      forkFrom && !row.superseded && h('button', {
        type: 'button', 'data-key': 'forkat ' + row.seq, onclick: () => forkFrom(row.seq),
      }, `Fork from step ${row.seq}`),
      row.replaced.length > 0 && h('details', { 'data-key': 'replaced ' + row.id },
        h('summary', {}, `Superseded (${row.replaced.length})`),
        h('ol', { class: 'plain' }, row.replaced.map((r) => stepRow(runID, { ...r, replaced: [] }, null, select))))));
}

// timelineView draws into box. draw returns the rows, for the open waits.
export function timelineView(runID, chartBox, box, forkFrom) {
  let limit = PAGE;
  let state = null;
  let entered = false;
  const picture = h('div', {});
  const list = h('div', {});
  const more = h('p', {});
  chartBox.append(picture);
  box.append(list, more);

  function select(id) {
    const target = list.querySelector(`details[data-key="row ${id}"]`);
    if (!target) return;
    for (let el = target; el; el = el.parentElement.closest('details')) {
      if (!el.open) unfold(el);
      el.open = true;
    }
    const summary = target.querySelector('summary');
    summary.focus({ preventScroll: true });
    summary.scrollIntoView({ block: 'nearest', behavior: moves() ? 'smooth' : 'auto' });
  }

  function paint() {
    const { run, t, count, canFork } = state;
    const rows = pick(t.rows, limit);
    sync(picture, [rows.some((r) => r.segments.length) &&
      ['chart', `${count} ${rows.length} ${run.status}`, () => chart(t, rows, select)]]);
    const drawn = !entered && picture.querySelector('.chart');
    if (drawn) {
      entered = true;
      enter(drawn);
    }
    let unwinding = false;
    const longest = Math.max(0, ...rows.filter((r) => r.seq != null).map(spent));
    sync(list, rows.flatMap((row) => {
      const heading = row.events[0].type === 'unwind_started' && !unwinding;
      unwinding ||= heading;
      const signature = [row.events.length, row.superseded, row.replaced?.length, row.undoneBy?.length, row.undoes?.id,
        row.claim?.to, row.claim?.crashed, row.segments.length, canFork,
        row.seq != null && Math.round((spent(row) / longest) * 50)].join(' ');
      return [
        heading && ['unwind', '', () => h('h3', {}, 'Unwind')],
        [String(row.id), signature, () => h('div', { class: 'card' }, h('ol', { class: 'plain' },
          row.seq == null ? runRow(runID, row) : stepRow(runID, row, canFork && forkFrom, select)))],
      ];
    }));
    // also in the rows that were kept: the longest step can have changed
    for (const el of list.querySelectorAll('.dur')) {
      el.firstChild.setAttribute('width', percent(Math.max(Math.min(el.dataset.ms / longest, 1), 0.02)));
    }
    const hidden = t.rows.length - rows.length;
    sync(more, [hidden > 0 && ['more', String(hidden), () => h('button', {
      type: 'button', 'data-key': 'more rows', onclick: () => { limit += PAGE; paint(); },
    }, `Show ${Math.min(PAGE, hidden)} more of ${hidden} hidden rows`)]]);
  }

  return (run, all, canFork) => {
    state = { run, t: build(run, all), count: all.length, canFork };
    paint();
    return state.t.rows;
  };
}

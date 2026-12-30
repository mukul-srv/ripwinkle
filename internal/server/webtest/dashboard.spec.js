const { default: AxeBuilder } = require('@axe-core/playwright');
const { test, expect, call, json, claim, logIn, TOKENS } = require('./fixtures');
const recorded = require('./testdata/histories.json');

const heading = (page, name) => page.getByRole('heading', { level: 1, name });
const rows = (page) => page.locator('tbody tr');
const runID = async (workflow) => (await json(`/v1/runs?workflow=${workflow}`)).runs[0].id;
// waits for the page to be drawn: a page change takes a frame or more
const go = async (page, hash) => {
  await page.evaluate((h) => { location.hash = h; }, hash);
  await expect(page.locator('#main')).toHaveAttribute('data-at', hash);
};
const PAGES = [['#/', 'Overview'], ['#/runs', 'Runs'], ['#/schedules', 'Schedules'], ['#/queues', 'Queues'], ['#/workers', 'Workers']];

// seedTimeline makes a run with a failed attempt, a retry delay, a compensated
// step, its undo, two workers and a large result, once.
async function seedTimeline() {
  if ((await json('/v1/runs?workflow=timeline')).runs.length) return;
  await call('/v1/runs', 'POST', { workflow: 'timeline' });
  let task = await claim('timeline', 'first');
  const path = `/v1/worker/runs/${task.run.id}`;
  const write = (...events) => call(path + '/events', 'POST', { epoch: task.epoch, events }, TOKENS.worker);
  const event = (seq, type, name, data) => ({ seq, type, name, fp: `${name}${seq}`, data });
  await write(event(0, 'step_intent', 'reserve', { undo: true }));
  await write(event(0, 'step_completed', 'reserve', { attempt: 1, result: 'x'.repeat(2000) }));
  await write(event(1, 'step_intent', 'charge', {}));
  await write(event(1, 'step_attempt_failed', 'charge', { attempt: 1, error: { code: 'error', message: 'no' }, retry_delay_ms: 100 }));
  await call(path + '/suspend', 'POST', { epoch: task.epoch, wake_at: new Date(Date.now() + 100) }, TOKENS.worker);
  task = await claim('timeline', 'second');
  await write(event(1, 'step_failed', 'charge', { attempt: 2, error: { code: 'error', message: 'no' } }));
  // cancelled, not dead: the filter tests count the dead runs
  await call(`/v1/runs/${task.run.id}/cancel`, 'POST', {});
  await write({ type: 'unwind_started', data: { reason: 'cancel' } });
  await write(event(2, 'step_completed', 'reserve', { attempt: 1, result: null }));
  await call(path + '/finish', 'POST', { epoch: task.epoch, status: 'cancelled' }, TOKENS.worker);
}

// visit calls check on every page, with all its details open.
async function visit(page, check) {
  await seedTimeline();
  const hashes = [...PAGES, ['#/runs?view=action', 'Runs']];
  for (const workflow of ['keyed', 'parent', 'broken', 'timeline']) hashes.push(['#/run/' + await runID(workflow), 'Run']);
  for (const [hash, name] of hashes) {
    await go(page, hash);
    await expect(heading(page, name)).toBeVisible();
    await expect(page.locator('#main .loading')).toHaveCount(0);
    for (const summary of await page.locator('#main summary:visible').all()) await summary.click();
    // what was unfolded has faded in
    await page.evaluate(() => Promise.all(document.getAnimations()
      .filter((a) => a.timeline === document.timeline && a.effect.getComputedTiming().iterations !== Infinity)
      .map((a) => a.finished.catch(() => {}))));
    await check(hash);
  }
}

test.describe('login and role', () => {
  test('a wrong token is refused', async ({ page }) => {
    await page.goto('/dashboard.html');
    await page.getByLabel('Token (admin or read)').fill('nonsense');
    await page.keyboard.press('Enter');
    await expect(page.getByRole('alert')).toHaveText('The token was not accepted.');
    await expect(page.locator('#nav')).toBeHidden();
  });

  test('admin logs in, stays after a reload, and logs out', async ({ page }) => {
    await logIn(page);
    await expect(page.locator('#role')).toHaveText('');
    await page.reload();
    await expect(heading(page, 'Overview')).toBeVisible();
    await page.getByRole('button', { name: 'Log out' }).click();
    await expect(heading(page, 'Log in')).toBeVisible();
    await page.reload();
    await expect(heading(page, 'Log in')).toBeVisible();
  });

  test('a read token offers no change', async ({ page }) => {
    await logIn(page, TOKENS.read);
    await expect(page.locator('#role')).toHaveText('read only');
    const writes = page.locator('#main button:visible')
      .filter({ hasText: /Start|Send|Save|Pause|Delete|Edit|Run now|Retry|Cancel|Dismiss|Fork|Resume/ });
    await visit(page, async (hash) => {
      await expect(writes, hash).toHaveCount(0);
      await expect(page.locator('#main input[type=checkbox]:enabled:visible'), hash).toHaveCount(0);
    });
  });
});

test('each page shows the seeded data', async ({ page }) => {
  await logIn(page);
  const main = page.locator('#main');
  await expect(main).toContainText('Needs action');
  await expect(main).toContainText('Queue health');
  await page.getByRole('link', { name: 'Runs', exact: true }).click();
  await expect(rows(page).filter({ hasText: 'broken' })).toContainText('the broken failed');
  await rows(page).filter({ hasText: 'broken' }).getByRole('link').click();
  await expect(heading(page, 'Run')).toBeVisible();
  await expect(main).toContainText('run finished');
  await page.getByRole('link', { name: 'Schedules' }).click();
  await expect(page.getByRole('heading', { name: 'seeded' })).toBeVisible();
  await page.getByRole('link', { name: 'Queues' }).click();
  await expect(page.getByRole('form', { name: 'Limits of queue default' })).toBeVisible();
  await page.getByRole('link', { name: 'Workers' }).click();
  await expect(main).toContainText('seeder');
});

test('each run filter narrows the list', async ({ page }) => {
  const parent = await runID('parent');
  await call('/v1/runs', 'POST', { workflow: 'held' });
  await claim('held', 'filtering'); // only a running run has a worker
  const workflows = async (query) => (await json('/v1/runs?limit=100&' + query)).runs.map((r) => r.workflow).sort();
  const all = await workflows('');
  await logIn(page);
  await go(page, '#/runs');
  await expect(rows(page)).toHaveCount(all.length);

  const minute = (offset) => {
    const d = new Date(Date.now() + offset);
    return new Date(d - d.getTimezoneOffset() * 60000).toISOString().slice(0, 19);
  };
  const cases = [
    ['Status', 'dead', ['broken', 'forgotten']],
    ['Workflow', 'done', ['done']],
    ['Queue', 'other', ['keyed']],
    ['Worker', 'filtering', ['held']],
    ['Parent run', parent, ['kid']],
    ['Concurrency key', 'customer-7', ['keyed']],
    ['Idempotency key', 'order-42', ['keyed']],
    ['Waiting for signal (* is any)', 'approve', ['approval']],
    ['Created after', minute(3600000), []],
    ['Created before', minute(-3600000), []],
    ['Created after', minute(-3600000), all],
    ['Created before', minute(3600000), all],
    ['Dismissed', 'true', ['forgotten']],
  ];
  // not the form that starts a run, which has some of the same labels
  const filters = page.locator('form', { has: page.getByRole('button', { name: 'Filter' }) });
  for (const [label, value, want] of cases) {
    await go(page, '#/runs');
    await expect(page.getByRole('link', { name: 'Clear filters' })).toHaveCount(0);
    await page.getByText('Search', { exact: true }).click();
    if (!['Status', 'Workflow', 'Queue'].includes(label)) await page.getByText('More filters').click();
    // the label of a list holds its options too, so lists are found by their role
    if (label === 'Status' || label === 'Dismissed') await filters.getByRole('combobox', { name: label }).selectOption(value);
    else await filters.getByLabel(label, { exact: true }).fill(value);
    await page.getByRole('button', { name: 'Filter' }).click();
    await expect(page.getByRole('link', { name: 'Clear filters' }), label).toBeVisible();
    await expect.poll(async () => (await rows(page).locator('td[data-label=Workflow]').allInnerTexts()).sort(), { message: label })
      .toEqual(want);
  }
  await go(page, '#/runs?view=action');
  await expect(rows(page)).toHaveCount(2); // broken and stuck
  await go(page, '#/runs?view=waiting');
  await expect(rows(page)).toHaveCount(1);
});

test('a bulk action skips a run that changed meanwhile', async ({ page }) => {
  for (let i = 0; i < 3; i++) await call('/v1/runs', 'POST', { workflow: 'many' });
  const changed = (await json('/v1/runs?workflow=many')).runs.at(-1).id;
  await page.route('**/cancel', async (route) => {
    // the oldest run ends between the confirmation and its request
    if (route.request().url().includes(changed)) {
      const { epoch } = await claim('many');
      await call(`/v1/worker/runs/${changed}/finish`, 'POST', { epoch, status: 'succeeded' }, TOKENS.worker);
    }
    await route.continue();
  });
  await logIn(page);
  await go(page, '#/runs?workflow=many');
  await expect(rows(page)).toHaveCount(3);
  await page.getByLabel('Select page').check();
  await page.getByRole('button', { name: 'Cancel', exact: true }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel runs' }).click();
  await expect(page.locator('#main')).toContainText('Cancel finished: 2 done, 1 skipped, 0 failed.');
  expect((await json('/v1/runs?workflow=many&status=cancelled')).runs).toHaveLength(2);
});

test('a signal completes a run', async ({ page }) => {
  const id = await runID('approval');
  await logIn(page);
  await go(page, '#/run/' + id);
  await expect(page.locator('#main')).toContainText('Signal "approve"');
  await page.getByText('Send signal', { exact: true }).click();
  await expect(page.getByLabel('Signal name')).toHaveValue('approve');
  await page.getByLabel(/^Payload \(JSON/).fill('{"by":"tester"}');
  await page.getByRole('button', { name: 'Send', exact: true }).click();
  await expect(page.getByRole('alert')).toHaveText('Signal sent.');
  // the worker's part: take the woken run and finish it
  const { epoch } = await claim('approval');
  await call(`/v1/worker/runs/${id}/finish`, 'POST', { epoch, status: 'succeeded', output: 'approved' }, TOKENS.worker);
  await expect(page.locator('#main dl')).toContainText('succeeded');
});

test('editing a schedule keeps a large number exact', async ({ page }) => {
  const big = '12345678901234567890';
  await call('/v1/schedules/nightly', 'PUT', `{"cron":"@every 1h","workflow":"report","overlap":"skip","input":{"n":${big}}}`);
  await logIn(page);
  await go(page, '#/schedules');
  await page.locator('[data-key="edit nightly Edit"]').click();
  await expect(page.getByLabel(/^Input \(JSON/)).toHaveValue(new RegExp(big));
  await page.getByLabel(/^Cron \(UTC/).fill('@every 2h');
  await page.getByRole('button', { name: 'Save' }).click();
  await expect(page.getByRole('alert')).toHaveText('Saved nightly.');
  const saved = await call('/v1/schedules');
  expect(saved).toContain(big);
  expect(saved).toContain('@every 2h');
});

test('the page recovers when the server restarts', async ({ page, server }) => {
  await logIn(page);
  await go(page, '#/runs');
  await expect(page.locator('#live')).toHaveText('live');
  await server.stop();
  await expect(page.locator('#live')).toHaveText('reconnecting');
  await expect(page.getByRole('alert')).toHaveText('The server cannot be reached.');
  await server.start();
  await call('/v1/runs', 'POST', { workflow: 'after-restart' });
  await expect(page.locator('#live')).toHaveText('live');
  await expect(rows(page).filter({ hasText: 'after-restart' })).toBeVisible();
  await expect(page.getByRole('alert')).toHaveText('');
});

for (const width of [390, 400]) {
  test(`no page scrolls sideways at ${width} px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 800 });
    await logIn(page);
    await visit(page, async (hash) => {
      expect(await page.evaluate(() => document.documentElement.scrollWidth), hash).toBeLessThanOrEqual(width);
    });
  });
}

test('the keyboard alone does the work', async ({ page, browserName }) => {
  // Safari on macOS moves to links with Alt+Tab. Other WebKit builds have no key
  // for that, so there the link is focused by the test.
  const mac = process.platform === 'darwin';
  const tab = browserName === 'webkit' && mac ? 'Alt+Tab' : 'Tab';
  const tabTo = async (target, key = tab) => {
    for (let i = 0; i < 80; i++) {
      if (await target.evaluate((el) => el === document.activeElement)) return;
      await page.keyboard.press(key);
    }
    await expect(target).toBeFocused();
  };
  await page.goto('/dashboard.html');
  await expect(page.getByLabel('Token (admin or read)')).toBeFocused();
  await page.keyboard.type(TOKENS.admin);
  await page.keyboard.press('Enter');
  await expect(heading(page, 'Overview')).toBeFocused();
  // backwards to the menu: Tab past the end of a page leaves it in some browsers
  const link = page.getByRole('link', { name: 'Runs', exact: true });
  if (browserName === 'webkit' && !mac) await link.focus();
  else await tabTo(link, 'Shift+' + tab);
  await page.keyboard.press('Enter');
  await expect(heading(page, 'Runs')).toBeFocused();
  await tabTo(page.locator('summary', { hasText: 'Start run' }));
  await page.keyboard.press('Enter');
  await tabTo(page.locator('details[open] form input').first());
  await page.keyboard.type('typed');
  await page.keyboard.press('Enter');
  await expect(heading(page, 'Run')).toBeVisible();
  await expect(page.locator('#main dl')).toContainText('typed');
  await tabTo(page.getByRole('button', { name: 'Cancel', exact: true }));
  await page.keyboard.press('Enter');
  const dialog = page.getByRole('dialog');
  await expect(dialog.getByRole('button', { name: 'Go back' })).toBeFocused();
  await tabTo(dialog.getByRole('button', { name: 'Cancel run' }));
  await page.keyboard.press('Enter');
  await expect(page.locator('#main dl')).toContainText('cancelled');
  // the button is gone: focus must not fall out of the page
  await expect(heading(page, 'Run')).toBeFocused();
});

for (const scheme of ['light', 'dark']) {
  test(`no accessibility violation, ${scheme}`, async ({ page, browserName }) => {
    // WebKit draws a dark native button, but reports the light grey of the old
    // one as its background (seen in a screenshot)
    const wrong = (n) => browserName === 'webkit' && scheme === 'dark' && n.html.startsWith('<button') && n.any[0]?.data?.bgColor === '#c0c0c0';
    // the theme is the person's choice, not the system's
    await page.addInitScript((theme) => localStorage.setItem('theme', theme), scheme);
    const scan = async (where) => {
      const { violations } = await new AxeBuilder({ page }).analyze();
      expect(violations.flatMap((v) => v.nodes.filter((n) => !wrong(n)).map((n) => `${v.id} ${n.target}: ${n.any[0]?.message}`)), where).toEqual([]);
    };
    await page.goto('/');
    await scan('landing');
    await page.getByRole('link', { name: 'Open dashboard' }).click();
    await expect(heading(page, 'Log in')).toBeVisible();
    await scan('login');
    await logIn(page);
    await visit(page, scan);
  });
}

test('old dashboard bookmarks still open the requested page', async ({ page }) => {
  await page.goto('/#/queues');
  await page.getByLabel('Token (admin or read)').fill(TOKENS.admin);
  await page.keyboard.press('Enter');
  await expect(heading(page, 'Queues')).toBeVisible();
});

test('the timeline is a chart and a list', async ({ page }) => {
  await seedTimeline();
  await logIn(page);
  await go(page, '#/run/' + await runID('timeline'));
  const chart = page.locator('#main .chart');
  await expect(chart.locator('rect.band')).toHaveCount(2);
  await expect(chart).toContainText('second');
  await expect(chart.locator('.pick rect.bar.retry')).toHaveCount(1);
  await expect(chart.locator('.pick rect.bar.undo')).toHaveCount(1);
  await expect(page.getByRole('heading', { name: 'Unwind' })).toBeVisible();

  // a click in the chart opens the row of the list
  await chart.getByText('0. reserve', { exact: true }).first().click();
  const reserve = page.locator('details', { has: page.locator('summary', { hasText: '0. reserve' }) }).first();
  await expect(reserve.locator('summary').first()).toBeFocused();
  // the large result is fetched only when the events are opened
  await reserve.getByText('Events (2)').click();
  await expect(reserve.locator('pre')).toContainText('x'.repeat(2000));
  await reserve.getByRole('button', { name: 'Undone by 2. reserve' }).click();
  await expect(page.locator('summary', { hasText: '2. reserve' })).toBeFocused();
  await reserve.getByRole('button', { name: 'Fork from step 0' }).click();
  await expect(page.getByLabel('From step')).toBeFocused();

  // the list alone, with the keyboard
  const charge = page.locator('summary', { hasText: '1. charge' });
  await charge.focus();
  await page.keyboard.press('Enter');
  await expect(page.locator('#main')).toContainText(/retry delay: \d+ ms/);

  await page.setViewportSize({ width: 400, height: 800 });
  await expect(chart).toBeVisible();
  await expect(charge).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(400);
});

test('a long history shows the latest rows first', async ({ page }) => {
  const rows = recorded.retries.events.filter((e) => e.seq == null);
  await call('/v1/runs', 'POST', { workflow: 'long' });
  const id = await runID('long');
  const events = Array.from({ length: 600 }, (_, i) => ({ ...rows[0], id: i + 1, seq: i, type: 'marker', name: 'now', data: { value: i } }));
  await page.route('**/events?view=summary&after=0', (route) => route.fulfill({ json: { events } }));
  await logIn(page);
  await go(page, '#/run/' + id);
  const summaries = page.locator('#main summary', { hasText: '. now' });
  await expect(summaries).toHaveCount(500);
  await expect(summaries.first()).toContainText('100. now');
  await page.getByRole('button', { name: 'Show 100 more of 100 hidden rows' }).click();
  await expect(summaries).toHaveCount(600);
});

const SCREENS = [{ width: 1440, height: 900 }, { width: 1280, height: 720 }, { width: 1024, height: 700 }];
// what is in the window of a page that does not scroll, yet cannot be seen
const clipped = (page) => page.evaluate(() => {
  const scrolls = (el) => {
    for (let p = el.parentElement; p && p.id !== 'main'; p = p.parentElement) {
      if (/auto|scroll/.test(getComputedStyle(p).overflowY)) return true;
    }
    return false;
  };
  return [...document.querySelectorAll('#main *')].filter((el) => {
    if (el.parentElement.closest('svg, .vh, thead') || el.closest('.vh, thead') || !el.checkVisibility() || scrolls(el)) return false;
    const r = el.getBoundingClientRect();
    return r.width > 1 && r.height > 1 && (r.right > innerWidth + 1 || r.bottom > innerHeight + 1);
  }).map((el) => `${el.tagName} ${el.getAttribute('class')} ${el.textContent.slice(0, 30)}`).slice(0, 5);
});
// how far the page, and the part under the menu, are taller than the window
const overflow = (page) => page.evaluate(() => {
  const main = document.getElementById('main');
  window.scrollTo(0, 1e6);
  return { page: document.documentElement.scrollHeight - innerHeight, main: main.scrollHeight - main.clientHeight, at: scrollY };
});

test('no page scrolls on a desktop screen', async ({ page }) => {
  await seedTimeline();
  await logIn(page);
  const hashes = [...PAGES, ['#/runs?view=action', 'Runs']];
  for (const workflow of ['keyed', 'parent', 'broken', 'timeline']) hashes.push(['#/run/' + await runID(workflow), 'Run']);
  for (const size of SCREENS) {
    await page.setViewportSize(size);
    for (const [hash, name] of hashes) {
      await go(page, hash);
      await expect(heading(page, name)).toBeVisible();
      await expect(page.locator('#main .loading')).toHaveCount(0);
      expect(await overflow(page), `${hash} at ${size.width}`).toEqual({ page: 0, main: 0, at: 0 });
      expect(await clipped(page), `${hash} at ${size.width}`).toEqual([]);
    }
  }
});

const fits = (panel) => panel.evaluate((el) => el.scrollHeight - el.clientHeight);
// the cards and rows that the end of their panel cuts in two
const cut = (page) => page.evaluate(() => [...document.querySelectorAll('.pass, .tickets > li:not([hidden]), .gaps > li')]
  .filter((el) => {
    const r = el.getBoundingClientRect();
    const end = el.closest('.panel').getBoundingClientRect().bottom;
    return r.top < end - 1 && r.bottom > end + 1;
  }).map((el) => el.textContent.slice(0, 30)));

test('five queues fit the overview', async ({ page }) => {
  // two workflows each: the longest word a card says
  for (const queue of ['q-a', 'q-b', 'q-c']) {
    for (const workflow of ['fit', 'fit-more']) await call('/v1/runs', 'POST', { workflow, queue });
  }
  await logIn(page);
  const queues = page.getByRole('region', { name: 'Queues', exact: true });
  for (const size of SCREENS) {
    await page.setViewportSize(size);
    await expect(queues.locator('.pass')).toHaveCount(5);
    await expect.poll(() => cut(page), `${size.width}`).toEqual([]);
    expect(await fits(queues), `${size.width}`).toBeLessThanOrEqual(1);
    await expect(queues).not.toHaveAttribute('tabindex');
  }
});

test('long lists scroll in their panel', async ({ page }) => {
  for (let i = 0; i < 40; i++) await call('/v1/runs', 'POST', { workflow: 'tall', queue: 'q' + (i % 12) });
  for (let i = 0; i < 12; i++) {
    await call('/v1/runs', 'POST', { workflow: 'broke' + i });
    const { run, epoch } = await claim('broke' + i);
    await call(`/v1/worker/runs/${run.id}/finish`, 'POST', { epoch, status: 'dead', error: { code: 'e', message: 'no' } }, TOKENS.worker);
  }
  await logIn(page);
  // the last item of the panel is out of sight, and the keyboard reaches it
  const reaches = async (name, items) => {
    const panel = page.getByRole('region', { name, exact: true });
    const last = panel.locator(items).last();
    await expect(last).not.toBeInViewport();
    await expect(panel).toHaveAttribute('tabindex', '0');
    await panel.focus();
    await page.keyboard.press('End');
    await expect(last).toBeInViewport();
    expect((await overflow(page)).page).toBe(0);
  };
  for (const size of SCREENS) {
    await page.setViewportSize(size);
    await go(page, '#/runs');
    await expect(rows(page)).toHaveCount(50);
    await reaches('Runs', 'tbody tr');
    await expect(page.getByRole('button', { name: 'Older' })).toBeInViewport();
    await go(page, '#/');
    await expect(heading(page, 'Overview')).toBeVisible();
    await expect(page.locator('.pass').first()).toBeVisible();
    await expect.poll(() => cut(page), `${size.width}`).toEqual([]);
    await expect(page.locator('h2 .more')).toHaveText(/^\u2193 \d+ more$/);
    await reaches('Queues', '.pass');
    await reaches('Runs that need action', 'li');
    await expect(page.locator('.need .num')).toBeInViewport();
    // the rest is one link away
    await expect(page.getByRole('link', { name: /^View \d+ stopped runs$/ })).toBeInViewport();
    await go(page, '#/queues');
    await expect(heading(page, 'Queues')).toBeVisible();
    await reaches('Queues', 'form');
  }
});

test('only runs that are alike share a ticket, and each stays one step away', async ({ page }) => {
  const ids = [];
  for (const message of ['twin', 'twin', 'twin', 'other error']) {
    await call('/v1/runs', 'POST', { workflow: 'twins' });
    const { run, epoch } = await claim('twins');
    await call(`/v1/worker/runs/${run.id}/finish`, 'POST', { epoch, status: 'dead', error: { code: 'e', message } }, TOKENS.worker);
    if (message === 'twin') ids.push(run.id);
  }
  await page.setViewportSize({ width: 390, height: 800 }); // nothing is hidden to fit
  await logIn(page);
  const tickets = page.locator('.tickets > li').filter({ hasText: 'twins' });
  await expect(tickets).toHaveCount(2);
  const group = tickets.filter({ hasText: /twin(?!s)/ });
  await expect(group.locator('.count')).toHaveText('\u00d73');
  await group.locator('summary').focus();
  await page.keyboard.press('Enter');
  for (const id of ids) await expect(group.locator(`a[href="#/run/${id}"]`)).toBeVisible();
  // a refresh that rebuilds the list keeps the group open and the focus
  await call('/v1/runs', 'POST', { workflow: 'twins-more' });
  const { run, epoch } = await claim('twins-more');
  await call(`/v1/worker/runs/${run.id}/finish`, 'POST', { epoch, status: 'dead', error: { code: 'e', message: 'new' } }, TOKENS.worker);
  await expect(page.locator('.tickets')).toContainText('twins-more');
  await expect(group.locator('details')).toHaveAttribute('open', '');
  await expect(group.locator('summary')).toBeFocused();
});

test('a ticket with the focus stays when the window gets smaller', async ({ page }) => {
  for (let i = 0; i < 8; i++) {
    await call('/v1/runs', 'POST', { workflow: 'kept' + i });
    const { run, epoch } = await claim('kept' + i);
    await call(`/v1/worker/runs/${run.id}/finish`, 'POST', { epoch, status: 'dead', error: { code: 'e', message: 'kept ' + i } }, TOKENS.worker);
  }
  await page.setViewportSize({ width: 1440, height: 1200 });
  // the workflows without a worker of other tests would take the room
  await page.route('**/v1/overview', (route) => route.fulfill({
    json: { queues: [{ queue: 'default', runs: { dead: 8 }, waiting_for_signal: 0 }], ended: [], unserved: [], outbox: 0 },
  }));
  await logIn(page);
  const shown = page.locator('.tickets > li:not([hidden])');
  await expect(shown.nth(3)).toBeVisible();
  const before = await shown.count();
  const last = shown.nth(before - 1).locator('.stub');
  const name = await last.textContent();
  await last.focus();
  await page.setViewportSize({ width: 1024, height: 700 });
  await page.waitForResponse('**/v1/overview'); // a refresh fits the panel again
  await expect(page.locator('.stub:focus')).toBeVisible();
  expect((await page.locator('.stub:focus').textContent()).slice(0, 5)).toBe(name.slice(0, 5));
  // without the focus it gives way
  await page.getByRole('link', { name: /^View \d+ stopped runs$/ }).focus();
  await expect.poll(() => shown.count()).toBeLessThan(before);
});

// stubbed serves an overview of n queues that differ only by what is given.
async function stubbed(page, n, runs = { running: 1 }) {
  await page.unroute('**/v1/overview');
  const queues = Array.from({ length: n }, (_, i) => ({ queue: 'c' + i, runs, waiting_for_signal: 0 }));
  await page.route('**/v1/overview', (route) => route.fulfill({ json: { queues, ended: [], unserved: [], outbox: 0 } }));
  await page.route('**/v1/runs?status=*', (route) => route.fulfill({ json: { runs: [] } }));
  await page.reload();
  await expect(page.locator('.pass')).toHaveCount(n);
}

test('from 1 to 12 queue cards leave no orphan', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await logIn(page);
  for (let n = 1; n <= 12; n++) {
    await stubbed(page, n);
    const rows = await page.locator('.pass').evaluateAll((cards) => {
      const rows = new Map();
      for (const c of cards) rows.set(c.offsetTop, [...(rows.get(c.offsetTop) || []), c.offsetWidth]);
      const full = cards[0].parentElement.clientWidth;
      // each row fills the width: its cards and the gaps between them
      return [...rows.values()].map((w) => ({ cards: w.length, short: full - w.reduce((a, b) => a + b, 0) - 14 * (w.length - 1) }));
    });
    const sizes = rows.map((r) => r.cards);
    expect(Math.max(...sizes) - Math.min(...sizes), `${n}: ${sizes}`).toBeLessThanOrEqual(1);
    for (const r of rows) expect(Math.abs(r.short), `${n}`).toBeLessThanOrEqual(4);
  }
});

test('a calm queue shows no zeros, and a healthy page says so', async ({ page }) => {
  await logIn(page);
  await stubbed(page, 1, { running: 1, queued: 0, dead: 0, blocked: 0 });
  await expect(page.locator('.pass .facts3 a')).toHaveCount(1); // only the way to all figures
  await expect(page.locator('.need')).toContainText('Nothing needs you');
  await expect(page.locator('.need :is(.split3, .help, .all)')).toHaveCount(0);
  await expect(page.locator('.people')).toContainText('Nobody');
  await expect(page.getByRole('link', { name: 'Nobody waiting for a signal' })).toBeVisible();
  await stubbed(page, 1, { running: 1, queued: 4, dead: 2, blocked: 1 });
  // at most two facts
  await expect(page.locator('.pass .facts3 a')).toHaveText([/2 dead/, /1 blocked/, '\u2192']);
});

test('on a phone the menu is one row, with the current page in sight', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 700 });
  await logIn(page);
  await go(page, '#/workers');
  const links = page.getByRole('navigation', { name: 'Main' }).getByRole('link');
  const boxes = await links.evaluateAll((all) => all.map((a) => [a.offsetTop, a.offsetHeight]));
  expect(new Set(boxes.map(([top]) => top)).size).toBe(1);
  for (const [, height] of boxes) expect(height).toBeGreaterThanOrEqual(44);
  await expect(links.last()).toBeInViewport({ ratio: 1 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBe(0);
  // a count that comes later widens the menu, and the page stays in sight
  const queues = [{ queue: 'default', runs: { dead: 1234567 }, waiting_for_signal: 0 }];
  await page.route('**/v1/overview', (route) => route.fulfill({ json: { queues, ended: [], unserved: [], outbox: 0 } }));
  await expect.poll(async () => {
    await call('/v1/runs', 'POST', { workflow: 'later' });
    return page.locator('#need').textContent();
  }).toBe('1234567');
  await expect(links.last()).toBeInViewport({ ratio: 1 });
});

// unwound makes a run that started to unwind and then ended with status.
async function unwound(workflow, status, undo) {
  await call('/v1/runs', 'POST', { workflow });
  const { run, epoch } = await claim(workflow);
  const path = `/v1/worker/runs/${run.id}`;
  const write = (...events) => call(path + '/events', 'POST', { epoch, events }, TOKENS.worker);
  const event = (seq, type, name, data) => ({ seq, type, name, fp: `${name}${seq}`, data });
  const error = { code: 'error', message: `the ${workflow} failed` };
  const names = ['quote', 'reserve', 'charge'];
  for (let seq = 0; seq < 3; seq++) {
    await write(event(seq, 'step_intent', names[seq], { undo }));
    await write(event(seq, 'step_completed', names[seq], { attempt: 1, result: null }));
  }
  await write(event(3, 'step_intent', 'ship', {}));
  await write(event(3, 'step_failed', 'ship', { attempt: 1, error }));
  await write({ type: 'unwind_started', data: { reason: 'error' } });
  if (undo) {
    for (let seq = 4; seq < 7; seq++) {
      await write(event(seq, 'step_intent', 'undo ' + names[6 - seq], {}));
      await write(event(seq, 'step_completed', 'undo ' + names[6 - seq], { attempt: 1, result: null }));
    }
  }
  await call(path + '/finish', 'POST', { epoch, status, error }, TOKENS.worker);
  return run.id;
}
const retry = (page) => page.getByRole('button', { name: 'Retry', exact: true });

test('an unwound dead run is forked, not retried, and its timeline fits', async ({ page }) => {
  const id = await unwound('undone', 'dead', true);
  await expect(call(`/v1/runs/${id}/retry`, 'POST', {})).rejects.toThrow('compensated');
  await page.setViewportSize({ width: 1280, height: 720 });
  await logIn(page);
  await go(page, '#/run/' + id);
  await expect(page.getByRole('heading', { name: 'Timeline' })).toBeVisible();
  await expect(page.locator('#main .chart')).toContainText('ship');
  expect(await fits(page.getByRole('region', { name: 'Timeline', exact: true }))).toBeLessThanOrEqual(1);
  await expect(page.locator('#main .legend')).toBeInViewport();
  await expect(retry(page)).toHaveCount(0);
  await expect(page.getByRole('button', { name: 'Fork from step 0' }).first()).toBeVisible();
});

test('a fork after nothing was compensated starts at the failed step', async ({ page }) => {
  const id = await unwound('plain', 'dead', false);
  await expect(call(`/v1/runs/${id}/retry`, 'POST', {})).rejects.toThrow('compensated');
  await logIn(page);
  await go(page, '#/run/' + id);
  await expect(retry(page)).toHaveCount(0);
  await page.locator('[data-key="fork head"]').click();
  await expect(page.getByLabel('From step')).toHaveValue('3');
  // the server takes what the page proposes
  await page.getByRole('button', { name: 'Fork run' }).click();
  await expect(page).not.toHaveURL(new RegExp(id));
  await expect(page.locator('#main dl').first()).toContainText('queued');
});

test('a run blocked while it unwinds can be retried', async ({ page }) => {
  const id = await unwound('stopped', 'blocked', true);
  await logIn(page);
  await go(page, '#/run/' + id);
  await retry(page).click();
  await expect(page.locator('#main dl').first()).toContainText('queued');
});

test('a dead run that crashed while it unwound can be retried', async ({ page }) => {
  const id = await unwound('crashed', 'dead', true);
  const { epoch } = JSON.parse(await call('/v1/runs/' + id));
  // a real crash takes a lease of 30 s to show
  await page.route(`**/${id}/events?view=summary&after=0`, async (route) => {
    const body = await (await route.fetch()).json();
    body.events.push({ ...body.events.at(-1), id: body.events.at(-1).id + 1, type: 'run_crashed', epoch, seq: null });
    await route.fulfill({ json: body });
  });
  await logIn(page);
  await go(page, '#/run/' + id);
  await expect(retry(page)).toBeVisible();
});

test('a 640x360 window scrolls the page and reaches every action', async ({ page }) => {
  await page.setViewportSize({ width: 640, height: 360 });
  await logIn(page);
  await visit(page, async (hash) => {
    const unreachable = await page.evaluate(() => [...document.querySelectorAll('#main :is(a, button, input, select, summary)')]
      .filter((el) => {
        if (!el.checkVisibility() || el.closest('.vh, thead')) return false;
        el.scrollIntoView({ block: 'center', inline: 'nearest' });
        const r = el.getBoundingClientRect();
        return r.width > 1 && (r.top < -1 || r.bottom > innerHeight + 1 || r.left < -1 || r.right > innerWidth + 1);
      }).map((el) => el.outerHTML.slice(0, 80)));
    expect(unreachable, hash).toEqual([]);
    expect(await page.evaluate(() => getComputedStyle(document.body).overflowY), hash).not.toBe('hidden');
  });
});

test('a dialog closes on Escape, sends once, and keeps its runs over a refresh', async ({ page }) => {
  for (let i = 0; i < 2; i++) await call('/v1/runs', 'POST', { workflow: 'asked' });
  const sent = [];
  page.on('request', (r) => { if (r.url().endsWith('/cancel')) sent.push(r.url()); });
  await logIn(page);
  await go(page, '#/runs?workflow=asked');
  await expect(rows(page)).toHaveCount(2);
  const chosen = (await json('/v1/runs?workflow=asked')).runs[1].id;
  await page.getByLabel('Select run ' + chosen).check();
  const cancel = page.getByRole('button', { name: 'Cancel', exact: true });
  const dialog = page.getByRole('dialog');
  // by the keyboard: Safari does not focus a button that is clicked
  await cancel.focus();
  await page.keyboard.press('Enter');
  await expect(dialog).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(dialog).toHaveCount(0);
  await expect(cancel).toBeFocused();
  expect(sent).toEqual([]);

  await cancel.click();
  await call('/v1/runs', 'POST', { workflow: 'asked' });
  await expect(rows(page)).toHaveCount(3);
  await dialog.getByRole('button', { name: 'Cancel runs' }).evaluate((b) => { b.click(); b.click(); });
  await expect(page.locator('#main')).toContainText('Cancel finished: 1 done');
  expect(sent).toHaveLength(1);
  expect(sent[0]).toContain(chosen);
});

test('a refresh keeps the scroll, focus and selection of a panel', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  await logIn(page);
  await go(page, '#/runs');
  await expect(rows(page)).toHaveCount(50);
  const box = rows(page).nth(20).getByRole('checkbox');
  const name = await box.getAttribute('aria-label');
  await box.focus();
  await page.keyboard.press('Space');
  const panel = page.getByRole('region', { name: 'Runs', exact: true });
  const at = await panel.evaluate((el) => el.scrollTop);
  expect(at).toBeGreaterThan(0);
  await call('/v1/runs', 'POST', { workflow: 'newest' });
  await expect(rows(page).filter({ hasText: 'newest' })).toHaveCount(1);
  // a browser may move the scroll so that the rows in sight stay where they are
  expect(await panel.evaluate((el) => el.scrollTop)).toBeGreaterThanOrEqual(at);
  await expect(page.getByLabel(name)).toBeInViewport();
  await expect(page.getByLabel(name)).toBeFocused();
  await expect(page.getByLabel(name)).toBeChecked();
});

test('needs action is not rebuilt for a passing second', async ({ page }) => {
  // the same overview every time, but for the age of the unserved work, which
  // starts at zero: past two minutes it would show no seconds
  let first;
  let later = 0;
  await page.route('**/v1/overview', async (route) => {
    first ??= await (await route.fetch()).json();
    later += 7000;
    await route.fulfill({ json: { ...first, unserved: first.unserved.map((u) => ({ ...u, oldest_due_ms: later })) } });
  });
  await logIn(page);
  const need = page.locator('.need');
  const age = need.locator('[data-live^="["]').first(); // of unserved work
  const before = await age.textContent();
  await need.evaluate((el) => { el.dataset.mark = 'kept'; });
  await expect(age).not.toHaveText(before, { timeout: 30000 });
  await expect(need).toHaveAttribute('data-mark', 'kept');
});

test('a paused queue is marked, and resumed', async ({ page }) => {
  await call('/v1/queues/other', 'PUT', { paused: true });
  await logIn(page);
  const pass = page.locator('.pass', { has: page.getByRole('link', { name: 'other', exact: true }) });
  await expect(pass.locator('h2')).toContainText('paused');
  await expect(pass.locator('h2 svg[data-icon=idle]')).toHaveCount(1);
  await go(page, '#/queues');
  const form = page.getByRole('form', { name: 'Limits of queue other' });
  await form.getByText('Limits and counts').click();
  await expect(form.getByLabel('Paused')).toBeChecked();
  await form.getByLabel('Paused').uncheck();
  await form.getByRole('button', { name: 'Save' }).click();
  await expect.poll(async () => (await json('/v1/queues')).queues.find((q) => q.name === 'other').paused).toBe(false);
});

// the server answers for 2 s with the overview it has read
const inOverview = (workflow) => expect.poll(async () => (await json('/v1/overview')).unserved.map((u) => u.workflow))
  .toContain(workflow);

test('what needs action is counted in runs, the same in the menu', async ({ page }) => {
  for (let i = 0; i < 3; i++) await call('/v1/runs', 'POST', { workflow: 'nobody', queue: 'idle-queue' });
  await inOverview('nobody');
  await logIn(page);
  const { queues, unserved } = await json('/v1/overview');
  const sum = (list, value) => list.reduce((n, x) => n + value(x), 0);
  const all = sum(queues, (q) => (q.runs.dead || 0) + (q.runs.blocked || 0)) + sum(unserved, (u) => u.runs);
  await expect(page.locator('.need .num')).toHaveText(String(all));
  await expect(page.locator('#need')).toHaveText(String(all));
  const noWorker = page.locator('.need .split3 button');
  await expect(noWorker.locator('b')).toHaveText(String(sum(unserved, (u) => u.runs)));
  await expect(noWorker).toContainText('no worker');
  // the list has no filter for it: the button goes to the rows that link each
  await noWorker.click();
  await expect(page.locator('.need .gap').first()).toBeFocused();
});

test('a queue has the same state on Overview and on Queues', async ({ page }) => {
  await call('/v1/runs', 'POST', { workflow: 'nobody', queue: 'idle-queue' });
  await call('/v1/queues/other', 'PUT', { max_running: 1, paused: false });
  await inOverview('nobody');
  await logIn(page);
  const passes = page.locator('.pass');
  await expect(passes.first()).toBeVisible();
  const states = await passes.evaluateAll((els) => els.map((el) => [el.querySelector('h2 a').textContent,
    el.querySelector('h2 > span').textContent, el.className.replace(' pass', ''),
    el.querySelector('h2 svg').dataset.icon]));
  expect(states.map((s) => s[1])).toContain('no worker for nobody');
  await go(page, '#/queues');
  for (const [name, word, tone, shape] of states) {
    const form = page.getByRole('form', { name: 'Limits of queue ' + name, exact: true });
    await expect(form.locator('h2 > span')).toHaveText(word);
    await expect(form).toHaveClass(tone);
    await expect(form.locator('h2 svg')).toHaveAttribute('data-icon', shape);
  }
});

test('focus stays on an enabled control when a bulk action has nothing left to act on', async ({ page }) => {
  for (let i = 0; i < 2; i++) await call('/v1/runs', 'POST', { workflow: 'leaving' });
  await logIn(page);
  await go(page, '#/runs?workflow=leaving&status=queued');
  await expect(rows(page)).toHaveCount(2);
  const [{ id }] = (await json('/v1/runs?workflow=leaving')).runs;
  await page.getByLabel('Select run ' + id).check();
  await page.getByRole('button', { name: 'Cancel', exact: true }).press('Enter'); // by keyboard: WebKit does not focus a clicked button
  await call(`/v1/runs/${id}/cancel`, 'POST', {});
  await expect(rows(page)).toHaveCount(1);
  await page.getByRole('dialog').getByRole('button', { name: 'Go back' }).press('Enter');
  await expect(page.getByLabel('Select page')).toBeFocused();
});

test('going back from a question does not mark the button as done', async ({ page }) => {
  const { id } = JSON.parse(await call('/v1/runs', 'POST', { workflow: 'kept' }));
  await logIn(page);
  await go(page, '#/run/' + id);
  const cancel = page.getByRole('button', { name: 'Cancel', exact: true });
  await cancel.click();
  await page.getByRole('dialog').getByRole('button', { name: 'Go back' }).click();
  await expect(cancel).toBeEnabled();
  expect(await cancel.getAttribute('class') || '').not.toContain('done');
});

test('an error preview that is cut or empty is not shown as JSON', async ({ page }) => {
  await page.goto('/dashboard.html');
  const shown = await page.evaluate(async () => {
    const { errorText } = await import('/dom.js');
    return ['{"message":"caf\\u00', '{"message":"a\\nb \\u2', '{"message":"at C:\\\\u', '{"code":"x","message":""}', 'plain']
      .map(errorText);
  });
  expect(shown).toEqual(['caf', 'a\nb ', 'at C:\\u', '', 'plain']);
});

test('a schedule names the zone of its cron and of its next time', async ({ page }) => {
  await call('/v1/schedules/zoned', 'PUT', { cron: '0 2 * * *', workflow: 'report', overlap: 'skip', input: null });
  await logIn(page);
  await go(page, '#/schedules');
  const card = page.locator('.tk', { has: page.getByRole('heading', { name: 'zoned' }) });
  await expect(card).toContainText('0 2 * * * (UTC)');
  await expect(card.locator('dl > div', { hasText: 'Next time' })).toContainText(/(GMT|UTC|[A-Z]{3,4})([+-][\d:]+)?$/);
});

test('a fork that the server refuses says why, in sight', async ({ page }) => {
  const id = await unwound('refused', 'dead', false);
  const message = 'the HTTP call at position 2 has no result';
  // the gateway is off in these tests, so the refusal is given here
  await page.route(`**/${id}/fork`, (route) => route.fulfill({ status: 409, json: { error: { code: 'invalid_state', message } } }));
  await page.setViewportSize({ width: 390, height: 700 });
  await logIn(page);
  await go(page, '#/run/' + id);
  await page.locator('#main summary', { hasText: /^Fork$/ }).click();
  await page.getByRole('button', { name: 'Fork run' }).click();
  await expect(page.getByRole('alert')).toContainText(message);
  await expect(page.getByRole('alert')).toBeInViewport();
});

const theme = (page) => page.getByRole('button', { name: 'Light theme' });
const ground = (page) => page.evaluate(() => getComputedStyle(document.documentElement).backgroundColor);
const DARK = 'rgb(16, 18, 15)';
const LIGHT = 'rgb(233, 229, 218)';

test('dark is the default, and the choice of light is remembered', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await page.goto('/dashboard.html');
  await expect(heading(page, 'Log in')).toBeVisible();
  expect(await ground(page)).toBe(DARK);
  await expect(theme(page)).toHaveAttribute('aria-pressed', 'false');
  const box = await theme(page).boundingBox();
  expect([box.width, box.height]).toEqual([44, 44]);

  await theme(page).focus();
  await page.keyboard.press('Enter');
  await expect(theme(page)).toHaveAttribute('aria-pressed', 'true');
  await expect.poll(() => ground(page)).toBe(LIGHT);
  // applied by the script in the head, with no help from the app
  await page.route('**/app.js', (route) => route.fulfill({ contentType: 'text/javascript', body: '' }));
  await page.reload();
  expect(await ground(page)).toBe(LIGHT);
  await page.unroute('**/app.js');
  await page.reload();
  await logIn(page);
  await expect(theme(page)).toHaveAttribute('aria-pressed', 'true');
  await theme(page).click();
  await expect.poll(() => ground(page)).toBe(DARK);
  await page.reload();
  expect(await ground(page)).toBe(DARK);
});

test('the theme can be changed without storage', async ({ page }) => {
  await page.addInitScript(() => {
    Object.defineProperty(window, 'localStorage', { get() { throw new Error('blocked'); } });
  });
  await page.goto('/dashboard.html');
  await theme(page).click();
  await expect.poll(() => ground(page)).toBe(LIGHT);
  await expect(theme(page)).toHaveAttribute('aria-pressed', 'true');
});

// spy notes what is animated from a script.
const spy = (page) => page.addInitScript(() => {
  window.moved = [];
  const animate = Element.prototype.animate;
  Element.prototype.animate = function (...args) {
    window.moved.push(`${this.tagName} ${this.getAttribute('class') || ''}`);
    return animate.apply(this, args);
  };
});
const moved = (page) => page.evaluate(() => window.moved.splice(0));

test('reduced motion shows everything at once', async ({ page }) => {
  await seedTimeline();
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await spy(page);
  await logIn(page);
  await go(page, '#/run/' + await runID('timeline'));
  await expect(page.locator('#main .chart rect.bar.undo')).toHaveCount(1);
  await page.locator('#main summary', { hasText: '1. charge' }).click();
  expect(await moved(page)).toEqual([]);
  expect(await page.evaluate(() => document.getAnimations().length)).toBe(0);
});

test('a refresh replays no entrance and moves no focus', async ({ page }) => {
  await call('/v1/runs', 'POST', { workflow: 'growing' });
  const { run, epoch } = await claim('growing');
  const step = (seq) => call(`/v1/worker/runs/${run.id}/events`, 'POST',
    { epoch, events: [{ seq, type: 'step_completed', name: 'step', fp: 'step' + seq, data: { attempt: 1, result: null } }] }, TOKENS.worker);
  await step(0);
  await spy(page);
  await logIn(page);
  await go(page, '#/run/' + run.id);
  await expect(page.locator('#main .chart')).toBeVisible();
  expect((await moved(page)).some((m) => m.startsWith('rect'))).toBe(true);

  const first = page.locator('#main summary', { hasText: '0. step' });
  await first.click();
  await first.focus();
  await moved(page);
  await step(1);
  await expect(page.locator('#main summary', { hasText: '1. step' })).toBeVisible();
  const after = await moved(page);
  expect(after.filter((m) => m.startsWith('rect') || m.startsWith('path'))).toEqual([]);
  expect(after.filter((m) => m.startsWith('DIV card'))).toHaveLength(1); // only the new row
  await expect(first).toBeFocused();
});

test('no page scrolls while pages and themes change', async ({ page }) => {
  await page.setViewportSize({ width: 1024, height: 700 });
  await logIn(page);
  await page.evaluate(() => {
    window.most = 0;
    const measure = () => {
      window.most = Math.max(window.most, document.documentElement.scrollHeight - innerHeight,
        document.documentElement.scrollWidth - innerWidth);
      requestAnimationFrame(measure);
    };
    measure();
  });
  for (const [hash, name] of [...PAGES].reverse()) {
    await go(page, hash);
    await expect(heading(page, name)).toBeVisible();
    await expect(page.locator('#main .loading')).toHaveCount(0);
  }
  await theme(page).click();
  await expect(theme(page)).toHaveAttribute('aria-pressed', 'true');
  await theme(page).click();
  expect(await page.evaluate(() => window.most)).toBe(0);
});

test('a long worker name stays inside the chart on a phone', async ({ page }) => {
  await call('/v1/runs', 'POST', { workflow: 'long-name' });
  const { run, epoch } = await claim('long-name', 'worker-' + 'w'.repeat(80));
  await call(`/v1/worker/runs/${run.id}/finish`, 'POST', { epoch, status: 'succeeded' }, TOKENS.worker);
  await page.setViewportSize({ width: 390, height: 800 });
  await logIn(page);
  await go(page, '#/run/' + run.id);
  const name = page.locator('#main .chart text.worker');
  await expect(name).toContainText('\u2026');
  const [right, edge] = await name.evaluate((el) => [el.getBoundingClientRect().right,
    el.closest('.plot').getBoundingClientRect().right]);
  expect(right).toBeLessThanOrEqual(edge + 0.01); // the two sides are rounded on their own
});

test('a list of runs ends on a whole row, says how many follow, and links each by a short ID', async ({ page }) => {
  for (let i = 0; i < 30; i++) await call('/v1/runs', 'POST', { workflow: 'listed' });
  await page.setViewportSize({ width: 1280, height: 720 });
  await logIn(page);
  await go(page, '#/runs?workflow=listed');
  await expect(rows(page)).toHaveCount(30);
  const link = rows(page).first().getByRole('link');
  const id = await link.getAttribute('title');
  await expect(link).toHaveAccessibleName(`${id.slice(-8)}, full ID ${id}`);
  await expect(link).toHaveText(id.slice(-8));
  await expect(rows(page).first().locator('td[data-label=Created]')).toHaveText(/^\d+ s ago$/);
  await expect(page.locator('#main > .more')).toHaveText(/^\u2193 \d+ more$/);
  const panel = page.getByRole('region', { name: 'Runs', exact: true });
  const halves = () => panel.evaluate((el) => {
    const end = el.getBoundingClientRect().bottom;
    return [...el.querySelectorAll('tbody tr')].map((r) => r.getBoundingClientRect())
      .filter((r) => r.top < end - 1 && r.bottom > end + 1).length;
  });
  await expect.poll(halves).toBe(0);
  // and the fit settles: it does not ask for itself again and again
  expect(await page.locator('#main > .more').evaluate((el) => new Promise((done) => {
    let writes = 0;
    const seen = new MutationObserver((all) => { writes += all.length; });
    seen.observe(el, { childList: true });
    setTimeout(() => { seen.disconnect(); done(writes); }, 500);
  }))).toBeLessThan(10);
  // at the end nothing follows
  await panel.evaluate((el) => el.scrollTo(0, el.scrollHeight));
  await expect(page.locator('#main > .more')).toHaveText('');
  // the page holds the whole ID
  await link.click();
  await expect(page.locator('#main dl')).toContainText(id);
});

test('folded parts of a run, a queue and a schedule open to what they hold', async ({ page }) => {
  await seedTimeline();
  await call('/v1/schedules/folded', 'PUT', { cron: '@every 1h', workflow: 'report', overlap: 'allow', input: null });
  await logIn(page);
  await go(page, '#/run/' + await runID('timeline'));
  await expect(page.getByLabel('From step')).toBeHidden();
  await page.locator('#main summary', { hasText: /^Fork$/ }).click();
  await expect(page.getByLabel('From step')).toBeVisible();
  await expect(page.locator('#main .stats')).toContainText('total');
  // the legend names only what is drawn
  await expect(page.locator('#main .legend > span:visible', { hasText: 'gateway' })).toHaveCount(0);
  await expect(page.locator('#main .legend > span:visible', { hasText: 'compensation' })).toHaveCount(1);
  await go(page, '#/queues');
  const form = page.getByRole('form', { name: 'Limits of queue default', exact: true });
  await expect(form.locator('.big')).toContainText('running');
  await expect(form.getByLabel('Max depth')).toBeHidden();
  await form.getByText('Limits and counts').click();
  await expect(form.getByLabel('Max depth')).toBeVisible();
  await go(page, '#/schedules');
  const card = page.locator('.tk', { has: page.getByRole('heading', { name: 'folded' }) });
  await expect(card.locator('.big')).toContainText(/\d+ min to the next run/);
  await expect(card.getByText('allow', { exact: true })).toBeHidden();
  await card.getByText('Details').click();
  await expect(card.getByText('allow', { exact: true })).toBeVisible();
});

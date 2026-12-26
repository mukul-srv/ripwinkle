// The theme: dark unless light was chosen, whatever the system says. A classic
// script in the head, so that the choice is applied before the first paint.

(() => {
  const root = document.documentElement;
  const light = () => root.dataset.theme === 'light';
  try {
    if (localStorage.getItem('theme') === 'light') root.dataset.theme = 'light';
  } catch {
    // no storage: dark
  }
  // some touch browsers show :active only when a touch listener exists
  document.addEventListener('touchstart', () => {}, { passive: true });
  // viewTransition animates update where the browser can, else runs it at once
  // and returns nothing.
  window.viewTransition = (update) => {
    // WebKit crashes on a transition that changes this dashboard in a narrow window
    if (!document.startViewTransition || navigator.vendor === 'Apple Computer, Inc.' ||
      matchMedia('(prefers-reduced-motion: reduce)').matches) return void update();
    const transition = document.startViewTransition(update);
    transition.ready.catch(() => {}); // skipped: the update is made all the same
    return transition;
  };
  document.addEventListener('DOMContentLoaded', () => {
    const button = document.getElementById('theme');
    const mark = () => {
      button.setAttribute('aria-pressed', String(light()));
      button.title = light() ? 'Switch to the dark theme' : 'Switch to the light theme';
    };
    const swap = () => {
      if (light()) delete root.dataset.theme;
      else root.dataset.theme = 'light';
      mark();
      try {
        localStorage.setItem('theme', light() ? 'light' : 'dark');
      } catch {
        // the choice holds until the page is left
      }
    };
    button.addEventListener('click', () => {
      root.classList.add('theming');
      const done = () => root.classList.remove('theming');
      const transition = window.viewTransition(swap);
      if (transition) transition.finished.finally(done);
      else done();
    });
    mark();
  });
})();

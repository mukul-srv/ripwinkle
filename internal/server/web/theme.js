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
      if (!document.startViewTransition || matchMedia('(prefers-reduced-motion: reduce)').matches) return swap();
      root.classList.add('theming');
      const transition = document.startViewTransition(swap);
      transition.ready.catch(() => {}); // skipped: the theme is swapped all the same
      transition.finished.finally(() => root.classList.remove('theming'));
    });
    mark();
  });
})();

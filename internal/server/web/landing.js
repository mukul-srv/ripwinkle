// Keep existing run and filtered-list bookmarks, including same-page hash changes.
function openBookmark() {
  if (location.hash.startsWith('#/')) location.replace('/dashboard.html' + location.search + location.hash);
}
openBookmark();
window.addEventListener('hashchange', openBookmark);

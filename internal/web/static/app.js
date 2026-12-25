// The page works without this: it adds copy buttons, local times and a
// reload each minute.
'use strict';

for (const b of document.querySelectorAll('[data-copy]')) {
  b.hidden = false;
  b.addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText(b.dataset.copy);
      b.textContent = 'Copied';
    } catch {
      b.textContent = 'Copy failed';
    }
    setTimeout(() => { b.textContent = 'Copy'; }, 1500);
  });
}

for (const t of document.querySelectorAll('time[datetime]')) {
  const at = new Date(t.dateTime);
  if (isNaN(at)) continue;
  if ('clock' in t.dataset) t.textContent = at.toLocaleTimeString();
  else t.title = at.toLocaleString();
}

// Not while someone reads by keyboard, copies text or is elsewhere.
setInterval(() => {
  const busy = document.hidden || String(getSelection()) || document.activeElement !== document.body;
  if (!busy) location.reload();
}, 60000);

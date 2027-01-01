import RFB from '@novnc/novnc';

// Capsid ends a connection that carries nothing for 5 minutes, as that of a
// screen that doesn't change.
const REFRESH_INTERVAL_MS = 60_000;

class Viewer extends RFB {
  // Asks for what changed, which the server answers once something does.
  refresh(): void {
    RFB.messages.fbUpdateRequest(this._sock, true, 0, 0, this._fbWidth, this._fbHeight);
  }
}

function element<T extends HTMLElement>(id: string, kind: new () => T): T {
  const found = document.getElementById(id);
  if (!(found instanceof kind)) {
    throw new Error(`the page has no ${id}`);
  }
  return found;
}

const title = element('name', HTMLElement);
const status = element('status', HTMLElement);
const again = element('again', HTMLButtonElement);
const watching = element('watching', HTMLElement);
const viewOnly = element('view-only', HTMLInputElement);
const clipboard = element('clipboard', HTMLElement);
const toggle = element('clipboard-toggle', HTMLButtonElement);
const text = element('text', HTMLTextAreaElement);
const send = element('send', HTMLButtonElement);
const screen = element('screen', HTMLElement);

let current: Viewer | undefined;

function connect(): void {
  again.hidden = true;
  status.textContent = 'Connecting. A sandbox that sleeps wakes first.';
  // The page's address is also that of its socket.
  const socket = new WebSocket(location.href.replace(/^http/, 'ws'));
  const viewer = new Viewer(screen, socket, { shared: true });
  current = viewer;
  viewer.scaleViewport = true;
  viewer.viewOnly = viewOnly.checked;

  let refreshing: ReturnType<typeof setInterval> | undefined;
  viewer.addEventListener('connect', () => {
    status.textContent = '';
    refreshing = setInterval(() => viewer.refresh(), REFRESH_INTERVAL_MS);
    viewer.focus();
  });
  viewer.addEventListener('clipboard', (event) => {
    text.value = event.detail.text;
  });
  let refused = '';
  viewer.addEventListener('credentialsrequired', () => {
    refused = 'The VNC server asks for a password. Start it without one.';
    socket.close();
  });
  socket.addEventListener('close', (event) => {
    clearInterval(refreshing);
    status.textContent = refused || event.reason || 'The connection ended.';
    again.hidden = false;
  });
}

const name = document.documentElement.dataset.name ?? '';
title.textContent = name;
document.title = `${name} · Screen`;
if ('viewOnly' in document.documentElement.dataset) {
  viewOnly.checked = true;
  watching.hidden = true;
  toggle.hidden = true;
}
again.addEventListener('click', connect);
viewOnly.addEventListener('change', () => {
  if (current) {
    current.viewOnly = viewOnly.checked;
  }
});
toggle.addEventListener('click', () => {
  clipboard.hidden = !clipboard.hidden;
  toggle.setAttribute('aria-expanded', String(!clipboard.hidden));
});
send.addEventListener('click', () => {
  current?.clipboardPasteFrom(text.value);
  current?.focus();
});
connect();

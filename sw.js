// Кеш оболонки застосунку, щоб він відкривався навіть без інтернету.
// Після змін у файлах збільште номер версії тут і в index.html (?v=…) — телефони підтягнуть оновлення.
const CACHE = 'my-dvoye-v6';
const SHELL = ['./', 'index.html', 'app.js?v=6', 'questions.js?v=6', 'sea.js?v=6', 'manifest.webmanifest', 'icons/icon-192.png', 'icons/icon-512.png', 'icons/apple-touch-icon.png'];

self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(SHELL.map(u => new Request(u, { cache: 'reload' })))).then(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== CACHE).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});
const put = (req, res) => { if (res && res.ok) { const copy = res.clone(); caches.open(CACHE).then(c => c.put(req, copy)); } return res; };
self.addEventListener('fetch', e => {
  if (e.request.method !== 'GET') return;
  const u = new URL(e.request.url);
  if (u.origin === location.origin) {
    // спершу мережа (щоб оновлення доходили), без мережі — кеш
    // саму сторінку звіряємо з сервером щоразу: GitHub дозволяє тримати стару 10 хвилин
    e.respondWith(fetch(e.request, e.request.mode === 'navigate' ? { cache: 'no-cache' } : {}).then(r => put(e.request, r)).catch(() => caches.match(e.request, { ignoreSearch: true })));
  } else if (u.hostname === 'fonts.googleapis.com' || u.hostname === 'fonts.gstatic.com') {
    e.respondWith(caches.match(e.request).then(m => m || fetch(e.request).then(r => put(e.request, r))));
  }
  // ntfy.sh та інше — напряму, без кешу
});

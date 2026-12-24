// «Ми двоє» — гра для пари. Два телефони обмінюються зашифрованими
// повідомленнями через безкоштовні публічні MQTT-брокери (без реєстрації).
// Ключ шифрування виводиться з коду пари, тож брокер бачить лише шум.
{
'use strict';

const BANK = window.BANK || {};
const BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'];
const SALT = 'my-dvoye-v1';
const ABC = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const CODE_RE = /^[ABCDEFGHJKLMNPQRSTUVWXYZ23456789]{6}$/;
const app = document.getElementById('app');
const net = document.getElementById('net');

// ---------- дрібниці ----------
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const store = {
  get(k, d) { try { const v = localStorage.getItem(k); return v == null ? d : JSON.parse(v); } catch { return d; } },
  set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch {} },
  del(k) { try { localStorage.removeItem(k); } catch {} },
};
const rnd = (n, abc = 'abcdefghijkmnpqrstuvwxyz23456789') => [...crypto.getRandomValues(new Uint8Array(n))].map(x => abc[x % abc.length]).join('');
const shuffle = a => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const pctW = (x, n) => (n ? Math.round(100 * x / n) : 0) + '%';
const fmtDate = ts => new Date(ts).toLocaleDateString('uk-UA', { day: 'numeric', month: 'long' });
const appUrl = () => location.origin + location.pathname;
const qWord = n => ((n % 10 === 1 && n % 100 !== 11) || ([2, 3, 4].includes(n % 10) && ![12, 13, 14].includes(n % 100)) ? 'питання' : 'питань');
const qCount = n => n + ' ' + qWord(n);

let me = store.get('md:me', null);
if (!me || typeof me.id !== 'string') { me = { id: rnd(12), name: '' }; store.set('md:me', me); }

// ---------- шифрування ----------
const te = new TextEncoder(), td = new TextDecoder();
async function keyFor(code) {
  const base = await crypto.subtle.importKey('raw', te.encode(code), 'PBKDF2', false, ['deriveKey']);
  return crypto.subtle.deriveKey({ name: 'PBKDF2', salt: te.encode(SALT), iterations: 120000, hash: 'SHA-256' }, base, { name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']);
}
async function topicFor(code) {
  const h = new Uint8Array(await crypto.subtle.digest('SHA-256', te.encode(SALT + '|topic|' + code)));
  return 'mydvoye/v1/' + [...h.slice(0, 16)].map(x => x.toString(16).padStart(2, '0')).join('');
}
async function seal(key, obj) {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, te.encode(JSON.stringify(obj))));
  const out = new Uint8Array(12 + ct.length); out.set(iv); out.set(ct, 12);
  return out;
}
async function unseal(key, u) {
  const pt = await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u.slice(0, 12) }, key, u.slice(12));
  return JSON.parse(td.decode(pt));
}

// ---------- пара (кімната) і зв'язок ----------
// Кожен телефон публікує на брокер ОДНЕ «збережене» (retained) повідомлення —
// увесь свій стан (ім'я, створені раунди, відповіді), зашифрований.
// Підписка на всі такі повідомлення пари дає повну картину, навіть якщо
// партнер заходить через тиждень. Два брокери одночасно — для надійності.
let room = null;   // { code, base, key, env[], seen, links[], pending }
let S = null;      // стан, зібраний з усіх повідомлень

// Safari та іконка на екрані iPhone мають окрему пам'ять, тож одна людина може
// мати кілька id. Тут — які з чужих id насправді мої (yes), а які точно ні (no).
const aliasKey = code => 'md:alias:' + code;
function aliases() {
  const a = (room && store.get(aliasKey(room.code), null)) || {};
  return { yes: Array.isArray(a.yes) ? a.yes : [], no: Array.isArray(a.no) ? a.no : [] };
}

const okEnv = e => !!e && typeof e === 'object' && typeof e.u === 'string' && typeof e.p === 'string' && typeof e.t === 'string' && Number.isFinite(e.ts);

async function openRoom(code) {
  closeRoom();
  const saved = store.get('md:r:' + code, {});
  const r = {
    code, base: await topicFor(code), key: await keyFor(code),
    env: Array.isArray(saved.env) ? saved.env.filter(okEnv) : [], pending: true, links: [], got: new Set(),
  };
  keepRoom(r.base);
  r.seen = new Set(r.env.map(e => e.u));
  room = r;
  store.set('md:cur', code);
  build();
  const onState = () => { if (room !== r) return; if (r.links.some(L => L.up)) publishMine(); updateNet(); };
  r.links = BROKERS.map(url => mqttLink(url, r.base + '/+', (t, b) => receive(r, t, b), onState));
}
function saveRoom() { if (room) store.set('md:r:' + room.code, { env: room.env.slice(-3000) }); }
function closeRoom() { if (room) { room.links.forEach(L => L.close()); room.links = []; } }
function leaveRoom() {
  if (!room) return;
  // прибираємо свій збережений стан з брокера (порожнє retained-повідомлення)
  const topics = [me.id, ...aliases().yes].map(id => room.base + '/' + id), ts = Date.now();
  store.set('md:wipe', [...wipes(), ...BROKERS.map(url => ({ url, topics, ts }))]);
  room.links.forEach((L, i) => wipeWith(L, BROKERS[i], topics)); // саме закриє з'єднання, коли зітре
  store.del('md:r:' + room.code); store.del(aliasKey(room.code)); store.del('md:cur');
  room = null; S = null;
  updateNet();
}
// Якщо вийти без зв'язку й одразу закрити гру, стирання доробимо при наступному запуску.
const wipes = () => { const w = store.get('md:wipe', []); return Array.isArray(w) ? w.filter(x => x && typeof x.url === 'string' && Array.isArray(x.topics) && x.topics.length) : []; };
let wiping = [];
function wipeWith(L, url, topics) {
  wiping.push({ L, topics });
  L.wipe(topics, () => store.set('md:wipe', wipes().filter(w => !(w.url === url && w.topics[0] === topics[0]))));
}
function resumeWipes() {
  const w = wipes().filter(x => BROKERS.includes(x.url) && Date.now() - x.ts < 30 * 864e5);
  store.set('md:wipe', w);
  w.forEach(x => wipeWith(mqttLink(x.url, '', () => {}, () => {}), x.url, x.topics));
}
function keepRoom(base) { // повернулись у цю ж пару — стирати вже не треба
  const mine = x => x.topics[0].startsWith(base + '/');
  wiping.filter(mine).forEach(x => x.L.close());
  wiping = wiping.filter(x => !mine(x));
  if (wipes().some(mine)) store.set('md:wipe', wipes().filter(x => !mine(x)));
}
const isOnline = () => !!room && room.links.some(L => L.up);
function updateNet() {
  if (!room) { net.textContent = ''; net.className = 'net'; return; }
  const on = isOnline();
  net.textContent = on ? (room.pending ? 'надсилаю…' : "на зв'язку") : room.pending ? 'офлайн, надішлю пізніше' : "немає зв'язку";
  net.className = 'net ' + (on ? 'on' : 'off');
}
// Телефон «засинає» і тихо рве з'єднання — після паузи підключаємось наново.
let hiddenAt = 0;
document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'hidden') { hiddenAt = Date.now(); return; }
  if (room && Date.now() - hiddenAt > 15000) room.links.forEach(L => L.restart());
});
addEventListener('online', () => { if (room) room.links.forEach(L => L.restart()); });

async function receive(r, topic, bytes) {
  const who = topic.slice(r.base.length + 1);
  if (!who || !bytes.length) return;
  let data;
  try { data = await unseal(r.key, bytes); } catch { return; } // чуже або пошкоджене
  if (!data || !Array.isArray(data.env)) return;
  const live = r.got.has(who); // не перше (збережене) повідомлення, а новина наживо
  r.got.add(who);
  let changed = false;
  for (const e of data.env) {
    if (!okEnv(e) || e.p !== who || r.seen.has(e.u)) continue;
    r.seen.add(e.u); r.env.push(e); changed = true;
    if (e.t === 'round' && Array.isArray(e.qs)) markUsed(e.qs.map(q => q && q.id).filter(x => typeof x === 'string'));
  }
  if (changed && room === r) {
    const waited = ui.screen === 'room' && !S.maybeMe.length && (live || partnerPicks()), was = current();
    r.env.sort((a, b) => a.ts - b.ts);
    prune(r);
    saveRoom(); build();
    const T = current();
    if (waited && T && T !== was && T.id !== was?.id && T.by === S.partner) go('play', { rid: T.id, reveal: null, sel: { a: null, g: null } });
    else refresh();
  }
}

// Нова заявка чи довший список пострілів повністю замінюють попередні.
function prune(r) {
  const best = {}, key = e => (e.t === 'pick' ? 'pick|' + e.p : e.t === 'shots' ? 'shots|' + e.p + '|' + e.g : '');
  const rank = e => (e.t === 'pick' ? e.ts : Array.isArray(e.s) ? e.s.length : -1);
  for (const e of r.env) { const k = key(e); if (k && (!best[k] || rank(e) >= rank(best[k]))) best[k] = e; }
  r.env = r.env.filter(e => { const k = key(e); return !k || best[k] === e; });
}

function send(e) {
  if (!room) return;
  Object.assign(e, { u: rnd(14), p: me.id, n: me.name, ts: Date.now() });
  room.seen.add(e.u); room.env.push(e); room.pending = true;
  prune(room);
  if (e.t === 'round') markUsed(e.qs.map(q => q.id).filter(Boolean));
  saveRoom(); build(); updateNet();
  publishMine();
}

let pubT = 0, pubBusy = false;
function publishMine() { clearTimeout(pubT); pubT = setTimeout(doPublish, 250); }
async function doPublish() {
  const r = room;
  if (!r) return;
  if (pubBusy) { publishMine(); return; }
  pubBusy = true;
  try {
    const keep = new Set(S.list.slice(-15).map(R => R.id)); // останні 15 раундів
    let hi = null, claim = null;
    const seaFrom = Math.max(0, ...Object.keys(S.sea).map(Number)) - 10; // останні 10 боїв
    const mine = [];
    for (const e of r.env) {
      if (e.p !== me.id) continue;
      if (e.t === 'hi') hi = e;
      else if (e.t === 'pick') claim = e;
      else if (['sea', 'fleet', 'shots', 'quit'].includes(e.t)) { if (e.g > seaFrom) mine.push(e); }
      else if ((e.t === 'round' || e.t === 'ans') && keep.has(e.r)) mine.push(e);
    }
    if (claim) mine.push(claim);
    if (hi) mine.unshift(hi);
    const bytes = await seal(r.key, { v: 1, env: mine });
    if (room !== r) return; // поки шифрували, з пари вже вийшли
    let sent = false;
    for (const L of r.links) sent = L.publish(r.base + '/' + me.id, bytes) || sent;
    if (sent && room === r) r.pending = false;
  } catch { /* спробуємо при наступному підключенні */ }
  finally { pubBusy = false; updateNet(); }
}

// Мінімальний клієнт MQTT 3.1.1 поверх WebSocket (QoS 0, retained).
const cat = (...parts) => { const o = new Uint8Array(parts.reduce((t, p) => t + p.length, 0)); let k = 0; for (const p of parts) { o.set(p, k); k += p.length; } return o; };
const mstr = s => { const b = te.encode(s); return cat([b.length >> 8, b.length & 255], b); };
function pkt(head, body) {
  const v = [];
  let n = body.length;
  do { let d = n % 128; n = Math.floor(n / 128); if (n) d |= 128; v.push(d); } while (n);
  return cat([head], v, body);
}
function mqttLink(url, filter, onMsg, onState) {
  let ws = null, ping = 0, timer = 0, tries = 0, up = false, closed = false, heard = true, onUp = null, onPong = null, buf = new Uint8Array(0);
  function drop() {
    clearInterval(ping);
    if (ws) { ws.onopen = ws.onclose = ws.onerror = ws.onmessage = null; try { ws.close(); } catch {} ws = null; }
    buf = new Uint8Array(0);
    if (up) { up = false; onState(); }
  }
  function retry() { clearTimeout(timer); if (!closed) timer = setTimeout(open, Math.min(30000, 1500 * 2 ** tries++)); }
  function open() {
    drop();
    if (closed) return;
    try { ws = new WebSocket(url, ['mqtt']); } catch { retry(); return; }
    ws.binaryType = 'arraybuffer';
    clearTimeout(timer);
    timer = setTimeout(() => { if (!up) { drop(); retry(); } }, 10000); // сервер не відповів
    ws.onopen = () => ws.send(pkt(0x10, cat(mstr('MQTT'), [4, 2, 0, 60], mstr('md' + rnd(14)))));
    ws.onmessage = ev => { heard = true; buf = cat(buf, new Uint8Array(ev.data)); parse(); };
    ws.onclose = ws.onerror = () => { drop(); retry(); };
  }
  function parse() {
    while (buf.length >= 2) {
      let len = 0, mul = 1, i = 1, b;
      do { if (i >= buf.length) return; b = buf[i++]; len += (b & 127) * mul; mul *= 128; } while (b & 128);
      if (buf.length < i + len) return;
      const head = buf[0], body = buf.slice(i, i + len);
      buf = buf.slice(i + len);
      const type = head >> 4;
      if (type === 2) { // CONNACK
        if (body[1] !== 0) { drop(); retry(); return; }
        clearTimeout(timer); tries = 0; up = true;
        if (onUp) { onUp(); return; }
        ws.send(pkt(0x82, cat([0, 1], mstr(filter), [0]))); // SUBSCRIBE
        heard = true;
        ping = setInterval(() => {
          if (!heard) { drop(); retry(); return; } // на минулий ping ніхто не відповів
          heard = false;
          try { ws.send(new Uint8Array([0xc0, 0])); } catch {}
        }, 15000);
        onState();
      } else if (type === 3) { // PUBLISH
        const tl = (body[0] << 8) | body[1];
        let p = 2 + tl;
        if ((head >> 1) & 3) p += 2;
        onMsg(td.decode(body.subarray(2, 2 + tl)), body.slice(p));
      } else if (type === 13 && onPong) onPong();
    }
  }
  open();
  const publish = (topic, bytes) => { if (!up || !ws) return false; try { ws.send(pkt(0x31, cat(mstr(topic), bytes))); return true; } catch { return false; } };
  const close = () => { closed = true; clearTimeout(timer); try { if (ws && up) ws.send(new Uint8Array([0xe0, 0])); } catch {} drop(); };
  return {
    get up() { return up; },
    publish, close,
    // стерти збережене з брокера й закритись; якщо зв'язку ще нема — дочекатись його
    // (брокер обробляє все по черзі, тож відповідь на ping означає, що стерто)
    wipe(topics, done) {
      onUp = () => {
        topics.forEach(t => publish(t, new Uint8Array(0)));
        onPong = () => { onPong = null; close(); done?.(); };
        clearTimeout(timer); timer = setTimeout(() => { drop(); retry(); }, 5000);
        try { ws.send(new Uint8Array([0xc0, 0])); } catch {}
      };
      setTimeout(close, 60000);
      if (up) onUp();
    },
    restart() { if (closed) return; tries = 0; clearTimeout(timer); open(); },
  };
}

// ---------- стан гри ----------
function cleanQ(x) {
  if (!x || typeof x.q !== 'string' || !x.q.trim()) return null;
  const q = { q: x.q.slice(0, 200), c: typeof x.c === 'string' ? x.c.slice(0, 40) : '', id: typeof x.id === 'string' ? x.id.slice(0, 60) : '' };
  if (x.w) return { ...q, w: 1 };
  if (!Array.isArray(x.o)) return null;
  const o = x.o.filter(s => typeof s === 'string' && s.trim()).map(s => s.slice(0, 120)).slice(0, 5);
  return o.length >= 2 ? { ...q, o } : null;
}
function build() {
  S = { players: {}, rounds: {}, list: [], partner: null, maybeMe: [], picks: {}, sea: {} };
  if (!room) return;
  // У парі рівно двоє: мої id (з усіх моїх пристроїв) — це я, решта — партнер.
  const al = aliases(), mine = new Set([me.id, ...al.yes]);
  S.partner = room.env.find(e => !mine.has(e.p))?.p || null;
  const canon = id => (mine.has(id) ? me.id : S.partner);
  const others = {};
  let myTs = Infinity;
  for (const e of room.env) {
    const who = canon(e.p), name = typeof e.n === 'string' ? e.n.trim().slice(0, 30) : '';
    const P = S.players[who] ||= { name: '' };
    if (name) P.name = name;
    if (e.t === 'pick') S.picks[who] = { on: !!e.on, s: Number.isFinite(e.s) ? e.s : e.ts, ts: e.ts };
    if (e.t === 'round') S.picks[who] = null; // вибір зроблено
    if (['sea', 'fleet', 'shots', 'quit'].includes(e.t) && Number.isInteger(e.g) && e.g > 0 && e.g < 100000) {
      const G = S.sea[e.g] ||= { by: null, fleet: {}, shots: {}, quit: {} };
      if (e.t === 'sea') G.by ||= who;
      else if (e.t === 'fleet') { if (!G.fleet[who] && SEA.valid(e.f)) G.fleet[who] = { f: e.f, ts: e.ts }; }
      else if (e.t === 'quit') G.quit[who] = true;
      else if (Array.isArray(e.s) && e.s.length > (G.shots[who]?.length || 0)) G.shots[who] = e.s.slice(0, 200);
    }
    if (e.p === me.id) myTs = Math.min(myTs, e.ts);
    else if (!mine.has(e.p) && !al.no.includes(e.p)) { const o = others[e.p] ||= { id: e.p, name: '', ts: e.ts }; if (name) o.name = name; }
    if (e.t === 'round' && typeof e.r === 'string' && !S.rounds[e.r] && Array.isArray(e.qs)) {
      const qs = e.qs.map(cleanQ).filter(Boolean);
      if (qs.length) {
        const R = { id: e.r, by: canon(e.p), mode: e.m === 'know' ? 'know' : 'same', qs, ts: e.ts, ans: {} };
        S.rounds[e.r] = R; S.list.push(R);
      }
    }
  }
  // Чи не заходжу я вдруге? Так, якщо тут уже є моє ім'я або двоє різних людей до мене.
  const low = s => s.toLocaleLowerCase('uk');
  const list = Object.values(others).filter(o => o.name);
  const same = list.filter(o => low(o.name) === low(me.name || ''));
  const before = list.filter(o => o.ts < myTs);
  if (same.length) S.maybeMe = same;
  else if (new Set(before.map(o => low(o.name))).size > 1) S.maybeMe = before;
  for (const e of room.env) {
    if (e.t !== 'ans') continue;
    const R = S.rounds[e.r];
    if (!R) continue;
    const q = Number.isInteger(e.i) ? R.qs[e.i] : null;
    if (!q) continue;
    const max = q.w ? 3 : q.o.length;
    if (!(Number.isInteger(e.a) && e.a >= 0 && e.a < max)) continue;
    const g = !q.w && Number.isInteger(e.g) && e.g >= 0 && e.g < max ? e.g : null;
    const A = R.ans[canon(e.p)] ||= {};
    if (!A[e.i]) A[e.i] = { a: e.a, g };
  }
}
const pName = () => (S && S.partner && S.players[S.partner]?.name) || 'Партнер';
const nameOf = id => id === me.id ? (me.name || 'Ти') : pName();
const current = () => (S && S.list.length ? S.list[S.list.length - 1] : null);
const roundById = id => (S && S.rounds[id]) || null;
const catName = c => (c === 'mine' ? 'Свої питання' : BANK[c]?.name || '');
const modeName = m => (m === 'know' ? 'Чи знаєш ти мене' : 'Наскільки ми схожі');
function myNext(R) { const A = R.ans[me.id] || {}; for (let i = 0; i < R.qs.length; i++) if (!A[i]) return i; return -1; }
function absWho(author, a) { return a === 2 ? 'both' : a === 0 ? author : (author === me.id ? S.partner : me.id); }
function label(q, a, author) {
  if (a == null) return '—';
  if (q.w) { const x = absWho(author, a); return x === 'both' ? 'Обоє однаково' : nameOf(x); }
  return q.o[a] ?? '—';
}
function isMatch(q, a, b) { return q.w ? absWho(me.id, a.a) === absWho(S.partner, b.a) : a.a === b.a; }
function stats(R) {
  const A = R.ans[me.id] || {}, B = (S.partner && R.ans[S.partner]) || {};
  const st = { n: R.qs.length, mine: Object.keys(A).length, theirs: Object.keys(B).length, both: 0, same: 0, iG: 0, iOk: 0, tG: 0, tOk: 0 };
  R.qs.forEach((q, i) => {
    const a = A[i], b = B[i];
    if (!a || !b) return;
    st.both++;
    if (isMatch(q, a, b)) st.same++;
    if (R.mode === 'know' && !q.w) {
      if (a.g != null) { st.iG++; if (a.g === b.a) st.iOk++; }
      if (b.g != null) { st.tG++; if (b.g === a.a) st.tOk++; }
    }
  });
  const p = (x, n) => (n ? Math.round(100 * x / n) : 0);
  st.pct = p(st.same, st.both);
  st.iPct = p(st.iOk, st.iG);
  st.tPct = p(st.tOk, st.tG);
  st.score = R.mode === 'know' && st.iG + st.tG ? p(st.iOk + st.tOk, st.iG + st.tG) : st.pct;
  st.done = st.mine === st.n && st.theirs === st.n;
  return st;
}
// Питання вибирає хтось один: хто перший відкрив «Новий раунд». Заявка діє 3 хв
// (і поновлюється, поки екран відкритий), щоб забутий телефон не блокував гру.
const PICK_TTL = 180000;
const livePick = id => { const p = S && id && S.picks[id]; return p && p.on && Date.now() - p.ts < PICK_TTL ? p : null; };
function partnerPicks() {
  const P = S && livePick(S.partner), M = livePick(me.id);
  return !!P && (!M || P.s < M.s || (P.s === M.s && S.partner < me.id));
}
function syncPick() { // моя заявка відповідає тому, чи відкрито в мене вибір
  if (!room || !S) return;
  const raw = S.picks[me.id], M = livePick(me.id);
  if (ui.screen === 'setup') { if (!M || Date.now() - M.ts > 60000) send({ t: 'pick', on: 1, s: M ? M.s : Date.now() }); }
  else if (raw && raw.on) send({ t: 'pick', on: 0 });
}
let wasPicking = false;
setInterval(() => {
  if (!room || document.visibilityState !== 'visible') return;
  if (ui.screen === 'setup') syncPick();
  const now = partnerPicks();
  if (now !== wasPicking) { wasPicking = now; refresh(); } // заявка партнера застаріла
}, 5000);
// Розділ 18+ вимкнено, доки на цьому телефоні не підтвердять вік. Другий потрапляє
// в раунд автоматично, тож його телефон теж спершу питає.
const isAdult = () => store.get('md:adult', false) === true;
const adultCard = (title, no) => `<div class="card" role="group" aria-label="Розділ 18+"><h2>${title}</h2>
  <p>Тут відверті питання про секс. Вам обом уже є 18, і поруч немає зайвих очей?</p>
  <button class="btn sun" data-act="adultYes">Так, нам є 18</button>${no}</div>`;
function newRound(cls, text) {
  return partnerPicks()
    ? `<div class="card" role="status"><h2>${esc(pName())} вибирає питання…</h2><p>Нічого натискати не треба: щойно вибір буде готовий, відкриється спільний раунд.</p></div>`
    : `<button class="btn ${cls}" data-act="setup">${text}</button>`;
}

// Обоє могли натиснути «Почати» й опинитися в різних раундах. Спільним вважаємо
// найновіший: на обох телефонах він однаковий, тож назустріч ніхто не розминеться.
function togetherRound(R) { // куди перейти з раунду R, щоб грати разом
  const T = current();
  if (!T || !S.partner || T.by !== S.partner) return null;
  const st = stats(T);
  if (st.mine >= st.n) return null;
  return !R || (T.id !== R.id && stats(R).theirs === 0) ? T : null;
}
function partnerElsewhere(R) { // я в спільному раунді, а партнер ще у своєму
  return R === current() && R.by === me.id && stats(R).theirs === 0
    && S.list.some(x => x !== R && x.by === S.partner && stats(x).theirs < x.qs.length);
}
function togetherCard(R) {
  const T = togetherRound(R), pn = esc(pName());
  if (T) return `<div class="card"><h2>${R ? `${pn} — в іншому раунді` : `${pn} вже чекає в раунді`}</h2>
    <p>${R ? 'Зараз у вас різні питання, тому відповідей не видно. Те, що вже є тут, збережеться.' : `${modeName(T.mode)} · ${qCount(T.qs.length)}. Якщо почати ще один, питання у вас будуть різні.`}</p>
    <button class="btn sun" data-act="play" data-r="${esc(T.id)}">Грати разом</button></div>`;
  if (R && partnerElsewhere(R)) return `<div class="card"><h2>${pn} — в іншому раунді</h2>
    <p>На телефоні партнера вже є кнопка «Грати разом»: після натискання питання стануть спільними.</p></div>`;
  return '';
}
function verdict(R, p) {
  if (R.mode === 'know') return p >= 85 ? 'Знаєте одне одного напам\'ять' : p >= 65 ? 'Дуже добре знаєте одне одного' : p >= 45 ? 'Ще є що відкривати' : 'Попереду стільки відкриттів';
  return p >= 90 ? 'Одна душа на двох' : p >= 75 ? 'Дуже схожі — аж підозріло' : p >= 55 ? 'Спільного багато, а сюрпризи теж є' : p >= 35 ? 'Протилежності притягуються' : 'Вам точно не нудно разом';
}

// ---------- морський бій ----------
// Бої нумеруються: якщо обоє натиснуть «Почати бій» разом, це той самий бій.
function seaGame(g) {
  const G = S.sea[g] || { fleet: {}, shots: {}, quit: {}, by: null }, P = S.partner;
  const a = G.fleet[me.id], b = P && G.fleet[P];
  const first = a && b ? (a.ts < b.ts || (a.ts === b.ts && me.id < P) ? 0 : 1) : 0; // хто перший розставив
  const r = SEA.replay({
    fleets: [a?.f, b?.f], first,
    shots: [G.shots[me.id] || [], (P && G.shots[P]) || []],
    quit: [!!G.quit[me.id], !!(P && G.quit[P])],
  });
  return { ...r, g, G, mine: a?.f || null, theirs: b?.f || null };
}
function seaCur() {
  const m = Math.max(0, ...Object.keys(S.sea).map(Number));
  return m && seaGame(m).winner == null ? m : m + 1;
}
function seaScore() {
  const w = [0, 0];
  for (const g of Object.keys(S.sea)) { const x = seaGame(+g).winner; if (x != null) w[x]++; }
  return w;
}
const seaScoreText = () => { const [a, b] = seaScore(); return a + b ? `Рахунок: ${esc(me.name || 'Ти')} ${a} : ${b} ${esc(pName())}` : ''; };
const SEA_RES = { miss: 'повз', hit: 'влучно!', sunk: 'корабель потоплено!' };
function seaStatus() { // що зараз із боєм і чи треба щось робити мені
  const g = seaCur(), x = seaGame(g), started = !!S.sea[g], pn = esc(pName());
  if (!started) return { urgent: false, text: 'Класичні правила: поле 10×10, влучання дає ще один хід.', btn: seaScoreText() ? 'Ще бій' : 'Почати бій' };
  if (!x.mine) return x.theirs || x.G.by === S.partner
    ? { urgent: true, title: `${pn} кличе в морський бій`, text: x.theirs ? 'Кораблі партнера вже на місцях.' : 'Розстав свої кораблі — і починаємо.', btn: 'До бою' }
    : { urgent: false, text: 'Твої кораблі ще не розставлені.', btn: 'Розставити кораблі' };
  if (!x.theirs) return { urgent: false, text: `Твої кораблі на місцях. ${pn} ще розставляє свої.`, btn: 'Відкрити бій' };
  return x.turn === 0 ? { urgent: true, title: 'Морський бій: твій хід', text: `Ворожих кораблів лишилось: ${x.left[1]}.`, btn: 'Стріляти' }
    : { urgent: false, text: `Зараз ходить ${pn}.`, btn: 'Відкрити бій' };
}
function seaCard(st) {
  const sc = seaScoreText();
  return `<div class="card"><h2>${st.title || 'Морський бій'}</h2><p>${st.text}</p>${sc ? `<p class="mute">${sc}</p>` : ''}
    <button class="btn ${st.urgent ? 'sun' : 'ghost'}" data-act="sea">${st.btn}</button></div>`;
}
function seaBoard({ cls = '', ships = [], marks = new Map(), last = null, live = false, title }) {
  const own = new Set(ships.flatMap(SEA.cells));
  let h = '';
  for (let i = 0; i < 10; i++) h += `<i class="ax" style="grid-area:1/${i + 2}">${SEA.LETTERS[i]}</i><i class="ax" style="grid-area:${i + 2}/1">${i + 1}</i>`;
  for (let c = 0; c < 100; c++) {
    const m = marks.get(c) || '', at = `style="grid-area:${Math.floor(c / 10) + 2}/${c % 10 + 2}" data-c="${c}"`;
    const k = `c ${m} ${c === last ? 'last' : ''} ${own.has(c) ? 'own' : ''}`;
    h += live && !m ? `<button class="${k}" ${at} data-act="fire" aria-label="${SEA.name(c)}"></button>` : `<i class="${k}" ${at}></i>`;
  }
  h += ships.map((s, i) => `<i class="ship ${SEA.cells(s).every(c => marks.get(c) === 'sunk') ? 'down' : ''}" data-i="${i}" style="${shipArea(s)}"></i>`).join('');
  return `<div class="sea ${cls}" role="group" aria-label="${title}">${h}</div>`;
}
const shipArea = ([x, y, l, v]) => `grid-area:${y + 2}/${x + 2}/span ${v ? l : 1}/span ${v ? 1 : l}`;
function seaLeft(fleet, marks) { // які кораблі ще на плаву
  const alive = fleet.filter(s => !SEA.cells(s).every(c => marks.get(c) === 'sunk')).map(s => s[2]);
  return `<div class="fleet">${SEA.LENS.map(l => { const k = alive.indexOf(l); if (k >= 0) alive.splice(k, 1); return `<span class="${k >= 0 ? '' : 'gone'}">${'<i></i>'.repeat(l)}</span>`; }).join('')}</div>`;
}
let drag = null;
function seaPlacing() { // тягнути — пересунути, торкнутись — розвернути
  const bd = app.querySelector('.sea.place');
  if (!bd) return;
  const at = ev => { const r = bd.querySelector('[data-c="0"]').getBoundingClientRect(); return [Math.floor((ev.clientX - r.left) / r.width), Math.floor((ev.clientY - r.top) / r.height)]; };
  const rest = i => ui.fleet.filter((_, j) => j !== i);
  bd.addEventListener('pointerdown', ev => {
    const [x, y] = at(ev);
    if (x < 0 || y < 0 || x > 9 || y > 9) return;
    const i = ui.fleet.findIndex(s => SEA.cells(s).includes(y * 10 + x));
    if (i < 0) return;
    ev.preventDefault();
    try { bd.setPointerCapture(ev.pointerId); } catch {}
    const s = ui.fleet[i];
    drag = { i, dx: x - s[0], dy: y - s[1], to: s, moved: false, el: bd.querySelector(`.ship[data-i="${i}"]`) };
    drag.el.classList.add('held');
  });
  bd.addEventListener('pointermove', ev => {
    if (!drag) return;
    const [x, y] = at(ev), [, , l, v] = ui.fleet[drag.i], cl = (n, m) => Math.max(0, Math.min(m, n));
    const s = [cl(x - drag.dx, v ? 9 : 10 - l), cl(y - drag.dy, v ? 10 - l : 9), l, v];
    if (s.join() === drag.to.join()) return;
    drag.to = s; drag.moved = true;
    drag.el.style.cssText = shipArea(s);
    drag.el.classList.toggle('bad', !SEA.fits(s, rest(drag.i)));
  });
  const end = ev => {
    if (!drag) return;
    const { i, to, moved } = drag;
    drag = null; ui.seaHint = '';
    if (ev.type === 'pointerup') {
      const s = moved ? (SEA.fits(to, rest(i)) ? to : null) : SEA.rotate(ui.fleet, i);
      if (s) ui.fleet = ui.fleet.map((o, j) => (j === i ? s : o));
      else if (moved || ui.fleet[i][2] > 1) ui.seaHint = moved ? 'Сюди не можна: кораблі не мають торкатися.' : 'Тут тісно для розвороту — спершу пересунь корабель.';
    }
    render();
  };
  bd.addEventListener('pointerup', end);
  bd.addEventListener('pointercancel', end);
}

// ---------- банк і свої питання ----------
const custom = () => { const c = store.get('md:custom', []); return Array.isArray(c) ? c : []; };
function markUsed(ids) { if (!ids.length) return; const used = store.get('md:used', []); store.set('md:used', [...(Array.isArray(used) ? used : []), ...ids].slice(-1500)); }
function pick(cats, n) {
  const used = new Set(store.get('md:used', []));
  const pool = [];
  for (const c of cats) {
    const cat = BANK[c];
    if (!cat) continue;
    cat.qs.forEach((x, k) => pool.push(typeof x === 'string' ? { id: c + ':' + k, c, q: x, w: 1 } : { id: c + ':' + k, c, q: x[0], o: x.slice(1) }));
  }
  shuffle(pool);
  pool.sort((a, b) => used.has(a.id) - used.has(b.id)); // спершу ще не зіграні
  let out = cats.includes('mine') ? shuffle(custom().map(x => ({ id: 'mine:' + x.id, c: 'mine', q: x.q, ...(x.w ? { w: 1 } : { o: x.o }) }))).slice(0, n) : [];
  out = shuffle(out.concat(pool.slice(0, n - out.length)));
  return out;
}

// ---------- картинка: два серця ----------
const HP = 'M50 90C22 70 4 52 4 32 4 17 16 6 30 6c9 0 16 5 20 13C54 11 61 6 70 6c14 0 26 11 26 26 0 20-18 38-46 58z';
function heartChar(cls, x, fill, blush, look, d) {
  const e = look * 3;
  return `<g class="${cls}" style="transform:translateX(${d}px)"><g transform="translate(${x} 22) scale(1.18)">
    <path d="${HP}" fill="${fill}" stroke="#2b0a16" stroke-width="3.2" stroke-linejoin="round"/>
    <ellipse cx="${36 + e}" cy="40" rx="5.5" ry="7" fill="#2b0a16"/><ellipse cx="${64 + e}" cy="40" rx="5.5" ry="7" fill="#2b0a16"/>
    <circle cx="${38 + e}" cy="37" r="2.1" fill="#fff"/><circle cx="${66 + e}" cy="37" r="2.1" fill="#fff"/>
    <ellipse cx="${25 + e}" cy="55" rx="7" ry="4" fill="${blush}"/><ellipse cx="${75 + e}" cy="55" rx="7" ry="4" fill="${blush}"/>
    <path d="M${42 + e} 55q8 8 16 0" fill="none" stroke="#2b0a16" stroke-width="3.2" stroke-linecap="round"/>
  </g></g>`;
}
function scene(d = 0, pop = true) {
  // d — наскільки серця розійшлися (0 — разом)
  return `<svg class="scene" viewBox="0 0 360 160" role="img" aria-label="Два серця-персонажі">
    ${pop ? `<g class="pop"><path d="${HP}" transform="translate(167 0) scale(.26)" fill="#ff8fb1" stroke="#2b0a16" stroke-width="9"/></g>` : ''}
    ${heartChar('L', 66, '#ff8fb1', '#ff5c8a', 1, -d)}
    ${heartChar('R', 176, '#ffcf3f', '#ff8a6b', -1, d)}
  </svg>`;
}
function settleScene(d) {
  const L = app.querySelector('.scene .L'), R = app.querySelector('.scene .R');
  if (!L || !R) return;
  requestAnimationFrame(() => requestAnimationFrame(() => { L.style.transform = `translateX(${-d}px)`; R.style.transform = `translateX(${d}px)`; }));
}

// ---------- екрани ----------
const isIOS = /iPhone|iPad|iPod/.test(navigator.userAgent) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1);
const isInstalled = navigator.standalone === true || matchMedia('(display-mode: standalone)').matches;
const ui = {
  screen: 'start', rid: null, sel: { a: null, g: null }, reveal: null, leaving: false, animate: false, seaG: 0, fleet: null, seaHint: '', quitting: false, askAdult: false,
  setup: (() => { const s = store.get('md:setup', null); return s && Array.isArray(s.cats) ? s : { mode: 'same', cats: ['quick', 'taste', 'us', 'who'], n: 15 }; })(),
};

// Нова версія вже завантажилась: перезапускаємось там, де це нічого не перерве.
let stale = false;
function freshen() {
  const calm = ui.screen === 'room' || ui.screen === 'results' || (ui.screen === 'start' && document.activeElement?.tagName !== 'INPUT');
  if (stale && calm) { stale = false; location.reload(); }
}
function go(screen, extra = {}, push = true) {
  Object.assign(ui, { screen }, extra);
  if (push) try { history.pushState({ s: screen, rid: ui.rid }, ''); } catch {}
  render();
  scrollTo(0, 0);
  freshen();
}
addEventListener('popstate', ev => {
  const st = ev.state || {};
  let s = st.s || (room ? 'room' : 'start');
  if (!room && s !== 'start') s = 'start';
  ui.screen = s; ui.rid = st.rid || ui.rid; ui.reveal = null; ui.leaving = false;
  render();
});

function render() {
  if (!room && ui.screen !== 'start') ui.screen = 'start';
  if (ui.screen === 'setup' && partnerPicks()) { // партнер відкрив вибір раніше
    ui.screen = 'room';
    try { history.replaceState({ s: 'room', rid: ui.rid }, ''); } catch {}
  }
  syncPick();
  updateNet();
  const v = views[ui.screen] || views.start;
  const foc = document.activeElement?.closest?.('.sea') ? document.activeElement.dataset.c : null;
  app.innerHTML = v();
  if (foc) (app.querySelector(`button[data-c="${foc}"]`) || app.querySelector('.sea button'))?.focus({ preventScroll: true });
  after[ui.screen]?.();
}
function refresh() {
  if (drag) return; // саме тягнуть корабель — намалюємо, коли відпустять
  // нові дані від партнера: перемальовуємо лише екрани без полів вводу
  if (['room', 'setup', 'play', 'results', 'sea'].includes(ui.screen)) render(); else updateNet();
}

const views = {
  start() {
    const code = (new URLSearchParams(location.search).get('c') || '').toUpperCase();
    return `<section class="hero">${scene(0)}
      <h1>Наскільки ви схожі?</h1>
      <p class="lead">Гра для пари: кожен відповідає на своєму телефоні, а потім ви бачите відповіді одне одного.</p></section>
      ${isIOS && !isInstalled ? `<div class="card"><h2>На iPhone спершу додай гру на екран</h2>
        <p>У Safari натисни «Поділитися» → «На початковий екран» і відкрий гру вже з іконки.${CODE_RE.test(code) ? ` Там введи код <b>${esc(code)}</b>.` : ''}</p>
        <p class="mute">Safari та іконка зберігають дані окремо, тож краще одразу грати з іконки.</p></div>` : ''}
      <form class="card" id="startForm" novalidate>
        <label for="nm">Як тебе звати?</label>
        <input id="nm" maxlength="30" autocomplete="given-name" enterkeyhint="next" value="${esc(me.name)}" placeholder="Ім'я">
        <button class="btn" type="button" data-act="create">Створити пару</button>
        <p class="or">або, якщо партнер уже створив</p>
        <label for="cd">Код від партнера</label>
        <input id="cd" maxlength="8" autocomplete="off" autocapitalize="characters" spellcheck="false" enterkeyhint="go" value="${esc(CODE_RE.test(code) ? code : '')}" placeholder="K7M2QX">
        <button class="btn ghost" type="submit">Приєднатися</button>
        <p class="err" id="er" role="alert"></p>
      </form>
      <p class="note">Без реєстрації, реклами і платних питань. Відповіді шифруються кодом вашої пари.</p>`;
  },

  room() {
    const R = current();
    const links = `<nav class="links">
      <button data-act="custom">Свої питання (${custom().length})</button>
      <button data-act="invite">Код пари: ${esc(room.code)}</button>
      <button data-act="leave">${ui.leaving ? 'Точно вийти? Історія зникне з цього телефона' : 'Вийти з пари'}</button></nav>`;
    let html = `<section class="hero sm">${scene(S.partner ? 0 : 34, !!S.partner)}
      <h1>${esc(me.name || 'Ти')}${S.maybeMe.length ? '' : ` + ${S.partner ? esc(pName()) : '?'}`}</h1></section>`;
    if (S.maybeMe.length) {
      const names = [...new Map(S.maybeMe.map(o => [o.name.toLocaleLowerCase('uk'), o.name])).values()];
      html += `<div class="card"><h2>Це теж ти?</h2>
        <p>У цій парі вже є ${names.map(n => `<b>${esc(n)}</b>`).join(' та ')}. Якщо це ти з іншого пристрою чи браузера, історія об'єднається.</p>
        ${names.map(n => `<button class="btn" data-act="itsme" data-v="${esc(n)}">Так, ${esc(n)} — це я</button>`).join('')}
        <button class="btn ghost" data-act="notme">${names.length > 1 ? 'Ні, я тут уперше' : 'Ні, це мій партнер'}</button></div>`;
      return html + links; // спершу з'ясовуємо, хто це, щоб відповіді не змішались
    }
    if (!S.partner) {
      html += `<div class="card"><h2>Надішли код партнеру</h2>
        <div class="code" aria-label="Код пари">${esc(room.code)}</div>
        <button class="btn sun" data-act="invite">Поділитися запрошенням</button>
        <p class="mute">Партнер відкриває «Ми двоє», пише своє ім'я і цей код. Починати можна вже зараз — твої відповіді дочекаються.</p></div>`;
    }
    const sea = S.partner ? seaStatus() : null;
    if (sea && sea.urgent) html += seaCard(sea);
    if (R) {
      const st = stats(R);
      const myLeft = st.mine < st.n;
      html += `<div class="card"><h2>${st.done ? 'Останній раунд' : 'Поточний раунд'}</h2>
        <p class="mute">${modeName(R.mode)} · ${qCount(st.n)} · ${esc(fmtDate(R.ts))}</p>
        <div class="row"><span class="who">${esc(me.name || 'Ти')}</span><div class="bar"><i style="width:${pctW(st.mine, st.n)}"></i></div><span class="num">${st.mine}/${st.n}</span></div>
        <div class="row"><span class="who">${esc(pName())}</span><div class="bar sun"><i style="width:${pctW(st.theirs, st.n)}"></i></div><span class="num">${st.theirs}/${st.n}</span></div>
        ${myLeft ? `<button class="btn" data-act="play" data-r="${esc(R.id)}">${st.mine ? 'Продовжити' : 'Грати'}</button>` : ''}
        <button class="btn ${myLeft ? 'ghost' : ''}" data-act="results" data-r="${esc(R.id)}">${st.done ? `Результат: ${st.score}%` : 'Відповіді й результат'}</button>
      </div>`;
    }
    html += newRound(R && !stats(R).done ? 'ghost' : 'sun', R ? 'Новий раунд' : 'Обрати питання і почати');
    if (!R && !partnerPicks()) html += '<p class="note">Питання вибирає хтось один — другий одразу потрапить у той самий раунд.</p>';
    if (sea && !sea.urgent) html += seaCard(sea);
    const past = S.list.slice(0, -1).filter(x => { const st = stats(x); return st.mine || st.theirs; }).reverse();
    if (past.length) {
      html += `<div class="card"><h2>Ваші раунди</h2>${past.map(x => {
        const st = stats(x);
        return `<button class="hist" data-act="results" data-r="${esc(x.id)}"><span>${esc(fmtDate(x.ts))}<small>${modeName(x.mode)} · ${qCount(st.n)}${st.done ? '' : ' · не завершено'}</small></span><b>${st.both ? st.score + '%' : '…'}</b></button>`;
      }).join('')}</div>`;
    }
    return html + links;
  },

  setup() {
    const s = ui.setup;
    const cats = Object.keys(BANK).map(k => [k, BANK[k].name, BANK[k].qs.length]);
    const mine = custom().length;
    if (mine) cats.push(['mine', 'Свої питання', mine]);
    const total = cats.filter(c => s.cats.includes(c[0])).reduce((t, c) => t + c[2], 0);
    return `<button class="back" data-act="home">← До пари</button>
      <h1>Новий раунд</h1>
      ${togetherCard(null)}
      <div class="card">
        <h2>Режим</h2>
        <div class="seg">
          <button class="${s.mode === 'same' ? 'on' : ''}" data-act="mode" data-v="same" aria-pressed="${s.mode === 'same'}"><b>Наскільки ми схожі</b><span>Кожен відповідає про себе</span></button>
          <button class="${s.mode === 'know' ? 'on' : ''}" data-act="mode" data-v="know" aria-pressed="${s.mode === 'know'}"><b>Чи знаєш ти мене</b><span>Про себе + вгадати відповідь партнера</span></button>
        </div>
        <h2>Теми</h2>
        <div class="chips">${cats.map(([k, n, c]) => `<button class="chip ${s.cats.includes(k) ? 'on' : ''}" data-act="cat" data-v="${k}" aria-pressed="${s.cats.includes(k)}">${esc(n)} <small>${c}</small></button>`).join('')}</div>
        ${ui.askAdult ? adultCard('Гаряче 18+', '<button class="btn ghost" data-act="adultNo">Ні, не треба</button>') : ''}
        <h2>Скільки питань</h2>
        <div class="chips">${[10, 15, 20, 30].map(n => `<button class="chip ${s.n === n ? 'on' : ''}" data-act="count" data-v="${n}" aria-pressed="${s.n === n}">${n}</button>`).join('')}</div>
        <button class="btn" data-act="start" ${total ? '' : 'disabled'}>Почати раунд</button>
        <p class="mute">${total ? `У вибраних темах ${qCount(total)}. Ті, що вже були, потраплять у кінці черги.` : 'Обери хоча б одну тему.'}</p>
      </div>`;
  },

  play() {
    const R = roundById(ui.rid) || current();
    if (!R) return views.room();
    ui.rid = R.id;
    const st = stats(R);
    if (ui.reveal != null) return reveal(R, ui.reveal, st);
    const i = myNext(R);
    if (i < 0) { ui.screen = 'results'; ui.animate = true; return views.results(); }
    const q = R.qs[i];
    if (!isAdult() && R.qs.some(x => x.c === 'hot')) {
      return `<button class="back" data-act="home">← До пари</button><h1>Раунд 18+</h1>${adultCard(R.by === S.partner ? `${esc(pName())} вибирає «Гаряче 18+»` : 'Гаряче 18+', '<button class="btn ghost" data-act="home">Не зараз</button>')}`;
    }
    const know = R.mode === 'know' && !q.w;
    const opts = q.w ? ['Я', pName(), 'Обоє однаково'] : q.o;
    const ob = (kind, sel) => opts.map((o, k) => `<button class="opt ${kind === 'g' ? 'g' : ''} ${sel === k ? 'on' : ''}" data-act="pick" data-k="${kind}" data-v="${k}" aria-pressed="${sel === k}">${esc(o)}</button>`).join('');
    const ready = ui.sel.a != null && (!know || ui.sel.g != null);
    return `<div class="playtop"><button class="back" data-act="home">← До пари</button><span>${i + 1} з ${st.n}</span></div>
      <div class="bar top-bar"><i style="width:${pctW(i, st.n)}"></i></div>
      ${togetherCard(R)}
      <div class="card">
        <p class="cat">${esc(catName(q.c))}</p>
        <h2 class="qt">${esc(q.q)}</h2>
        ${know ? '<p class="step">Твоя відповідь</p>' : ''}
        ${ob('a', ui.sel.a)}
        ${know ? `<p class="step">А що обере ${esc(pName())}?</p>${ob('g', ui.sel.g)}` : ''}
        <button class="btn" data-act="answer" data-i="${i}" ${ready ? '' : 'disabled'}>Відповісти</button>
      </div>
      <p class="note">${esc(pName())}: ${st.theirs} з ${st.n} відповідей</p>`;
  },

  results() {
    const R = roundById(ui.rid) || current();
    if (!R) return views.room();
    ui.rid = R.id;
    const st = stats(R);
    const d = Math.round((100 - st.score) * 0.62);
    const A = R.ans[me.id] || {}, B = (S.partner && R.ans[S.partner]) || {};
    const mn = esc(me.name || 'Ти'), pn = esc(pName());
    let html = `<button class="back" data-act="home">← До пари</button>
      <section class="hero">${scene(ui.animate ? 70 : d, st.score >= 75 && st.both > 0)}
      ${st.both ? `<p class="big">${st.score}%</p><h1>${esc(verdict(R, st.score))}</h1>` : `<h1>Чекаємо відповіді</h1>`}
      ${st.done ? '' : `<p class="lead">${st.mine < st.n ? `Тобі лишилось ${qCount(st.n - st.mine)}. ` : ''}${st.theirs < st.n ? `${pn}: ${st.theirs} з ${st.n}. Результат оновиться сам.` : ''}</p>`}
      </section>`;
    html += togetherCard(st.done ? null : R);
    const sea = S.partner ? seaStatus() : null;
    if (st.done && sea && sea.urgent) html += seaCard(sea);
    if (st.mine < st.n) html += `<button class="btn sun" data-act="play" data-r="${esc(R.id)}">Відповідати далі</button>`;
    if (R.mode === 'know' && st.both) {
      html += `<div class="card"><h2>Хто кого краще знає</h2>
        <p class="mute">Скільки разів кожен правильно вгадує відповідь іншого</p>
        <div class="row"><span class="who">${mn}</span><div class="bar"><i style="width:${st.iPct}%"></i></div><span class="num">${st.iOk}/${st.iG}</span></div>
        <div class="row"><span class="who">${pn}</span><div class="bar sun"><i style="width:${st.tPct}%"></i></div><span class="num">${st.tOk}/${st.tG}</span></div>
        <p>Однакових відповідей: <b>${st.pct}%</b> (${st.same} з ${st.both})</p></div>`;
    } else if (st.both) {
      html += `<div class="card"><div class="row"><span class="who">Збіги</span><div class="bar sun"><i style="width:${st.pct}%"></i></div><span class="num">${st.same}/${st.both}</span></div></div>`;
    }
    const items = R.qs.map((q, i) => {
      const a = A[i], b = B[i];
      if (!a) return '';
      const hit = b && isMatch(q, a, b);
      let g = '';
      if (R.mode === 'know' && !q.w && b) {
        g = `<span>${mn} вгадує: <b>${esc(label(q, a.g, me.id))}</b>${a.g === b.a ? ' ✓' : ''}</span><span>${pn} вгадує: <b>${esc(label(q, b.g, S.partner))}</b>${b.g === a.a ? ' ✓' : ''}</span>`;
      }
      return `<li class="${hit ? 'hit' : ''}"><p class="q">${esc(q.q)}</p><div class="a">
        <span>${mn}: <b>${esc(label(q, a.a, me.id))}</b></span>
        <span>${pn}: <b>${b ? esc(label(q, b.a, S.partner)) : 'ще думає…'}</b></span>${g}</div></li>`;
    }).join('');
    html += `<div class="card"><h2>Усі відповіді</h2>${items ? `<ul class="list">${items}</ul>` : '<p class="empty">Тут з\'являться відповіді, щойно ти почнеш грати.</p>'}</div>`;
    html += newRound('sun', 'Новий раунд');
    if (st.both) html += `<button class="btn ghost" data-act="shareResult" data-r="${esc(R.id)}">Поділитися результатом</button>`;
    return html;
  },

  sea() {
    const g = ui.seaG || seaCur(), x = seaGame(g), pn = esc(pName()), sc = seaScoreText();
    ui.seaG = g;
    const back = '<button class="back" data-act="home">← До пари</button>';
    const quit = `<nav class="links"><button data-act="seaQuit">${ui.quitting ? 'Точно здатися?' : 'Здатися'}</button></nav>`;
    const l = x.last, said = l ? `${l.by ? pn : esc(me.name || 'Ти')}: ${SEA.name(l.c)} — ${SEA_RES[l.res]}` : '';
    const mineB = () => seaBoard({ cls: 'small', ships: x.mine, marks: x.marks[0], last: l && l.by === 1 ? l.c : null, title: 'Моє поле' });

    if (x.winner != null) {
      const next = seaCur(), again = S.sea[next] && S.sea[next].by === S.partner;
      return `${back}<section class="hero sm">${scene(0)}<h1>${x.winner === 0 ? 'Перемога!' : `${pn} перемагає`}</h1>
        <p class="lead">${x.byQuit ? `${x.winner === 0 ? pn : esc(me.name || 'Ти')} здається. ` : ''}${sc}</p></section>
        ${again ? `<div class="card"><h2>${pn} кличе на реванш</h2><button class="btn sun" data-act="seaNext">До бою</button></div>` : '<button class="btn sun" data-act="seaNext">Ще бій</button>'}
        ${x.theirs ? `<div class="card seacard"><h2>Поле: ${pn}</h2>${seaBoard({ ships: x.theirs, marks: x.marks[1], title: 'Поле партнера' })}</div>` : ''}
        ${x.mine ? `<div class="card seacard"><h2>Моє поле</h2>${mineB()}</div>` : ''}`;
    }
    if (!x.mine) {
      if (!ui.fleet) ui.fleet = SEA.random();
      return `${back}<h1>Розстав кораблі</h1>
        <div class="card seacard">
          <p>Тягни корабель, щоб пересунути. Торкнись, щоб розвернути.</p>
          ${seaBoard({ cls: 'place', ships: ui.fleet, title: 'Розстановка кораблів' })}
          <p class="err" role="alert">${esc(ui.seaHint)}</p>
          <button class="btn ghost" data-act="seaShuffle">Перемішати</button>
          <button class="btn" data-act="seaReady">До бою!</button>
          <p class="mute">${x.theirs ? `${pn} вже на позиції.` : 'Хто перший розставить кораблі, той і починає.'}</p>
        </div>`;
    }
    if (!x.ready) {
      return `${back}<h1>${pn} розставляє кораблі…</h1>
        <p class="lead">Бій почнеться сам. Можна поки повернутись до питань.</p>
        <div class="card seacard"><h2>Моє поле</h2>${mineB()}</div>${quit}`;
    }
    const my = x.turn === 0;
    return `${back}<div class="turn ${my ? 'my' : ''}" role="status"><b>${my ? 'Твій хід — стріляй' : `Ходить ${pn}`}</b><span>${said || (my ? 'Торкнись клітинки на полі партнера' : 'Зачекай трохи')}</span></div>
      <div class="card seacard"><h2>Поле: ${pn}</h2>
        ${seaBoard({ cls: my ? '' : 'wait', ships: x.theirs.filter(s => SEA.cells(s).every(c => x.marks[1].get(c) === 'sunk')), marks: x.marks[1], last: l && l.by === 0 ? l.c : null, live: my, title: 'Поле партнера' })}
        ${seaLeft(x.theirs, x.marks[1])}</div>
      <div class="card seacard"><h2>Моє поле</h2>${mineB()}</div>${quit}`;
  },

  custom() {
    const list = custom();
    return `<button class="back" data-act="${room ? 'home' : 'toStart'}">← Назад</button>
      <h1>Свої питання</h1>
      <form class="card" id="cqForm" novalidate>
        <label for="cq">Питання</label>
        <textarea id="cq" maxlength="200" placeholder="Напр. Яке наше найкраще спільне свято?"></textarea>
        <label class="check"><input type="checkbox" id="cw"> Це питання «Хто з нас…?» (варіанти: я / партнер / обоє)</label>
        <div id="cos">${[0, 1, 2, 3].map(k => `<input id="co${k}" maxlength="120" placeholder="Варіант ${k + 1}${k > 1 ? ' (не обов\'язково)' : ''}">`).join('')}</div>
        <button class="btn" type="submit">Додати питання</button>
        <p class="err" id="er" role="alert"></p>
      </form>
      <div class="card"><h2>Ваші питання (${list.length})</h2>
        ${list.length ? `<ul class="list">${list.map(x => `<li><button class="del" data-act="delq" data-v="${esc(x.id)}" aria-label="Видалити питання">Видалити</button><p class="q">${esc(x.q)}</p><div class="a">${x.w ? '<span>Хто з нас…?</span>' : x.o.map(o => `<span>${esc(o)}</span>`).join('')}</div></li>`).join('')}</ul>` : '<p class="empty">Поки порожньо. Додані питання з\'являться окремою темою, коли створюватимеш раунд.</p>'}
      </div>`;
  },
};

function reveal(R, i, st) {
  const q = R.qs[i];
  const A = (R.ans[me.id] || {})[i], B = S.partner ? (R.ans[S.partner] || {})[i] : null;
  const last = myNext(R) < 0;
  const mn = esc(me.name || 'Ти'), pn = esc(pName());
  let res = '';
  if (A && B) {
    res = isMatch(q, A, B) ? '<span class="badge yes">Збіг!</span>' : '<span class="badge no">Різні відповіді</span>';
    if (R.mode === 'know' && !q.w) {
      res += `<p class="guess">Влучні здогадки: ${mn} — <b>${A.g === B.a ? 'так' : 'ні'}</b>, ${pn} — <b>${B.g === A.a ? 'так' : 'ні'}</b></p>`;
    }
  } else {
    res = `<p class="mute">${pn} ще не відповідає на це питання. Як тільки відповідь прийде — вона з'явиться тут і в результатах.</p>`;
  }
  return `<div class="playtop"><button class="back" data-act="home">← До пари</button><span>${i + 1} з ${st.n}</span></div>
    <div class="bar top-bar"><i style="width:${pctW(i + 1, st.n)}"></i></div>
    ${togetherCard(R)}
    <div class="card">
      <p class="cat">${esc(catName(q.c))}</p>
      <h2 class="qt">${esc(q.q)}</h2>
      <div class="duo">
        <div><span>${mn}</span><b>${A ? esc(label(q, A.a, me.id)) : '—'}</b></div>
        <div class="${B ? '' : 'wait'}"><span>${pn}</span><b>${B ? esc(label(q, B.a, S.partner)) : 'ще думає…'}</b></div>
      </div>
      ${res}
      <button class="btn" data-act="next">${last ? 'До результатів' : 'Далі'}</button>
    </div>`;
}

const after = {
  sea() { seaPlacing(); },
  start() {
    const f = document.getElementById('startForm');
    f.addEventListener('submit', ev => { ev.preventDefault(); actions.join(); });
    document.getElementById('nm').addEventListener('keydown', ev => { if (ev.key === 'Enter') { ev.preventDefault(); document.getElementById('cd').focus(); } });
  },
  results() {
    const R = roundById(ui.rid);
    if (ui.animate && R) { ui.animate = false; settleScene(Math.round((100 - stats(R).score) * 0.62)); }
  },
  custom() {
    const cw = document.getElementById('cw'), cos = document.getElementById('cos');
    cw.addEventListener('change', () => { cos.hidden = cw.checked; });
    document.getElementById('cqForm').addEventListener('submit', ev => {
      ev.preventDefault();
      const q = document.getElementById('cq').value.trim();
      const o = [0, 1, 2, 3].map(k => document.getElementById('co' + k).value.trim()).filter(Boolean);
      const er = document.getElementById('er');
      if (!q) { er.textContent = 'Напиши питання.'; return; }
      if (!cw.checked && o.length < 2) { er.textContent = 'Потрібно хоча б два варіанти відповіді.'; return; }
      const list = custom();
      list.push(cw.checked ? { id: rnd(8), q, w: 1 } : { id: rnd(8), q, o });
      store.set('md:custom', list);
      if (!ui.setup.cats.includes('mine')) { ui.setup.cats.push('mine'); store.set('md:setup', ui.setup); }
      render();
    });
  },
};

function flash(btn, text) {
  if (!btn) return;
  const old = btn.textContent;
  btn.textContent = text;
  setTimeout(() => { btn.textContent = old; }, 1800);
}
async function shareText(text, url, btn) {
  try { if (navigator.share) { await navigator.share({ title: 'Ми двоє', text, url }); return; } }
  catch (e) { if (e && e.name === 'AbortError') return; }
  try { await navigator.clipboard.writeText(text + '\n' + url); flash(btn, 'Скопійовано — встав у чат'); }
  catch { flash(btn, 'Код: ' + (room ? room.code : '')); }
}

function readName() {
  const v = document.getElementById('nm').value.trim().slice(0, 30);
  if (!v) { document.getElementById('er').textContent = 'Напиши своє ім\'я — його побачить партнер.'; document.getElementById('nm').focus(); return null; }
  me.name = v; store.set('md:me', me);
  return v;
}

const actions = {
  async create() {
    if (!readName()) return;
    await openRoom(rnd(6, ABC));
    send({ t: 'hi' });
    go('room');
  },
  async join() {
    if (!readName()) return;
    const raw = document.getElementById('cd').value.toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (!CODE_RE.test(raw)) { document.getElementById('er').textContent = 'Код — це 6 символів, як-от K7M2QX (без літер O та I, без 0 та 1).'; document.getElementById('cd').focus(); return; }
    await openRoom(raw);
    send({ t: 'hi' });
    try { history.replaceState(null, '', location.pathname); } catch {}
    go('room');
  },
  invite(b) {
    shareText(`Давай пограємо в «Ми двоє» — тест для пари! Відкрий посилання і введи код ${room.code}`, appUrl() + '?c=' + room.code, b);
  },
  shareResult(b) {
    const R = roundById(b.dataset.r); if (!R) return;
    const st = stats(R);
    shareText(`${me.name} + ${pName()}: ${st.score}% — ${verdict(R, st.score)} (гра «Ми двоє», ${modeName(R.mode).toLowerCase()})`, appUrl(), b);
  },
  itsme(b) {
    const a = aliases(), v = b.dataset.v.toLocaleLowerCase('uk');
    const ids = S.maybeMe.filter(o => o.name.toLocaleLowerCase('uk') === v).map(o => o.id);
    const rest = S.maybeMe.filter(o => !ids.includes(o.id)).map(o => o.id);
    store.set(aliasKey(room.code), { yes: [...a.yes, ...ids], no: [...a.no, ...rest] });
    build(); render();
  },
  notme() {
    const a = aliases();
    store.set(aliasKey(room.code), { yes: a.yes, no: [...a.no, ...S.maybeMe.map(o => o.id)] });
    build(); render();
  },
  home() { go('room', { reveal: null, leaving: false }); },
  toStart() { go('start'); },
  setup() { go('setup', { leaving: false }); },
  sea() {
    const g = seaCur();
    if (!S.sea[g]) send({ t: 'sea', g });
    go('sea', { seaG: g, fleet: null, seaHint: '', quitting: false, leaving: false });
  },
  seaNext() { actions.sea(); },
  seaShuffle() { ui.fleet = SEA.random(); ui.seaHint = ''; render(); },
  seaReady() {
    if (!SEA.valid(ui.fleet) || seaGame(ui.seaG).mine) return;
    send({ t: 'fleet', g: ui.seaG, f: ui.fleet });
    ui.fleet = null; render(); scrollTo(0, 0);
  },
  fire(b) {
    const x = seaGame(ui.seaG), c = +b.dataset.c;
    if (!x.ready || x.winner != null || x.turn !== 0 || x.marks[1].has(c)) return;
    ui.quitting = false;
    send({ t: 'shots', g: ui.seaG, s: [...(x.G.shots[me.id] || []), c] });
    render();
    if (seaGame(ui.seaG).winner != null) scrollTo(0, 0);
  },
  seaQuit() {
    if (!ui.quitting) { ui.quitting = true; render(); return; }
    ui.quitting = false;
    send({ t: 'quit', g: ui.seaG }); render(); scrollTo(0, 0);
  },
  custom() { go('custom', { leaving: false }); },
  mode(b) { ui.setup.mode = b.dataset.v; store.set('md:setup', ui.setup); render(); },
  cat(b) {
    const v = b.dataset.v, c = ui.setup.cats;
    ui.askAdult = v === 'hot' && !c.includes(v) && !isAdult();
    if (ui.askAdult) { render(); return; }
    ui.setup.cats = c.includes(v) ? c.filter(x => x !== v) : [...c.filter(x => !(v === 'hot' && x === 'kid') && !(v === 'kid' && x === 'hot')), v]; // дитячі спогади з 18+ не змішуємо
    store.set('md:setup', ui.setup); render();
  },
  adultYes() {
    store.set('md:adult', true); ui.askAdult = false;
    if (ui.screen === 'setup') actions.cat({ dataset: { v: 'hot' } }); else render();
  },
  adultNo() { ui.askAdult = false; render(); },
  count(b) { ui.setup.n = +b.dataset.v; store.set('md:setup', ui.setup); render(); },
  start() {
    const qs = pick(ui.setup.cats, ui.setup.n);
    if (!qs.length) return;
    const r = rnd(8);
    send({ t: 'round', r, m: ui.setup.mode, qs });
    go('play', { rid: r, reveal: null, sel: { a: null, g: null } });
  },
  play(b) { go('play', { rid: b.dataset.r, reveal: null, sel: { a: null, g: null } }); },
  results(b) { go('results', { rid: b.dataset.r, animate: true }); },
  pick(b) { ui.sel[b.dataset.k] = +b.dataset.v; render(); },
  answer(b) {
    const R = roundById(ui.rid); if (!R) return;
    const i = +b.dataset.i;
    if (ui.sel.a == null || (R.ans[me.id] || {})[i]) return;
    send({ t: 'ans', r: R.id, i, a: ui.sel.a, g: ui.sel.g });
    ui.sel = { a: null, g: null };
    ui.reveal = i;
    render(); scrollTo(0, 0);
  },
  next() {
    const R = roundById(ui.rid);
    ui.reveal = null;
    if (R && myNext(R) < 0) go('results', { animate: true }, false);
    else { render(); scrollTo(0, 0); }
  },
  leave() {
    if (!ui.leaving) { ui.leaving = true; render(); return; }
    ui.leaving = false; leaveRoom(); go('start');
  },
  delq(b) { store.set('md:custom', custom().filter(x => x.id !== b.dataset.v)); render(); },
};
app.addEventListener('click', ev => {
  const b = ev.target.closest('[data-act]');
  if (!b || b.disabled || !app.contains(b)) return;
  const f = actions[b.dataset.act];
  if (f) { ev.preventDefault(); f(b); }
});

// ---------- старт ----------
async function boot() {
  if (!window.crypto || !crypto.subtle) {
    app.innerHTML = '<div class="card"><h2>Потрібне захищене з\'єднання</h2><p>Відкрийте гру за адресою, що починається з https://</p></div>';
    return;
  }
  const code = store.get('md:cur', null);
  if (typeof code === 'string' && CODE_RE.test(code)) { await openRoom(code); ui.screen = 'room'; }
  try { history.replaceState({ s: ui.screen }, ''); } catch {}
  render();
}
boot();

if ('serviceWorker' in navigator && (location.protocol === 'https:' || location.hostname === 'localhost')) {
  const sw = navigator.serviceWorker, had = !!sw.controller;
  let reg = null, asked = Date.now();
  addEventListener('load', () => sw.register('sw.js').then(r => { reg = r; }).catch(() => {}));
  sw.addEventListener('controllerchange', () => { if (had) { stale = true; freshen(); } });
  // гра могла лишатись відкритою кілька днів — перевіряємо оновлення, коли до неї повертаються
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState !== 'visible' || !reg || Date.now() - asked < 60000) return;
    asked = Date.now(); reg.update().catch(() => {});
  });
}
resumeWipes();
}

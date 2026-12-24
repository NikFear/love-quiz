// Морський бій: лише правила, без екранів і мережі.
// Корабель — [x, y, довжина, вертикальний 0|1], клітинка — число y * 10 + x.
{
'use strict';
const N = 10;
const LENS = [4, 3, 3, 2, 2, 2, 1, 1, 1, 1];
const LETTERS = 'АБВГДЕЖЗИК';

const cells = ([x, y, l, v]) => Array.from({ length: l }, (_, i) => (v ? (y + i) * N + x : y * N + x + i));
const box = ([x, y, l, v]) => [x, y, v ? x : x + l - 1, v ? y + l - 1 : y];
const inside = s => { const [x1, y1, x2, y2] = box(s); return x1 >= 0 && y1 >= 0 && x2 < N && y2 < N; };
// торкатися не можна навіть кутами
const touch = (a, b) => { const p = box(a), q = box(b); return p[0] <= q[2] + 1 && q[0] <= p[2] + 1 && p[1] <= q[3] + 1 && q[1] <= p[3] + 1; };
const fits = (s, others) => inside(s) && !others.some(o => touch(s, o));

function around(ship) {
  const [x1, y1, x2, y2] = box(ship), own = new Set(cells(ship)), out = [];
  for (let y = Math.max(0, y1 - 1); y <= Math.min(N - 1, y2 + 1); y++)
    for (let x = Math.max(0, x1 - 1); x <= Math.min(N - 1, x2 + 1); x++)
      if (!own.has(y * N + x)) out.push(y * N + x);
  return out;
}

function random() {
  const r = n => Math.floor(Math.random() * n);
  for (;;) {
    const f = [];
    for (const l of LENS) {
      for (let k = 0; k < 200; k++) {
        const s = [r(N), r(N), l, r(2)];
        if (fits(s, f)) { f.push(s); break; }
      }
    }
    if (f.length === LENS.length) return f;
  }
}

function valid(f) {
  return Array.isArray(f) && f.length === LENS.length
    && f.every(s => Array.isArray(s) && s.length === 4 && s.every(Number.isInteger) && (s[3] === 0 || s[3] === 1))
    && f.map(s => s[2]).sort((a, b) => b - a).join() === LENS.join()
    && f.every((s, i) => fits(s, f.filter((_, j) => j !== i)));
}

// Розворот на місці; якщо тісно — пробує трохи зсунути корабель.
function rotate(f, i) {
  const [x, y, l, v] = f[i], others = f.filter((_, j) => j !== i);
  if (l === 1) return null;
  for (let d = 0; d < l; d++)
    for (let e = 0; e < l; e++) {
      const s = v ? [x - d, y + e, l, 0] : [x + e, y - d, l, 1];
      if (fits(s, others)) return s;
    }
  return null;
}

// Уся гра відтворюється зі списків пострілів, тож обидва телефони завжди
// отримують однаковий результат, незалежно від годинників. 0 — я, 1 — партнер.
function replay({ fleets, first, shots, quit }) {
  const marks = [new Map(), new Map()], left = [LENS.length, LENS.length];
  const g = { ready: !!(fleets[0] && fleets[1]), turn: first, winner: null, byQuit: false, marks, left, last: null };
  if (g.ready) {
    const pos = [0, 0];
    while (g.winner == null && pos[g.turn] < shots[g.turn].length) {
      const by = g.turn, on = 1 - by, c = shots[by][pos[by]++];
      if (!Number.isInteger(c) || c < 0 || c >= N * N || marks[on].has(c)) continue;
      const ship = fleets[on].find(s => cells(s).includes(c));
      if (!ship) { marks[on].set(c, 'miss'); g.last = { by, c, res: 'miss' }; g.turn = on; continue; }
      marks[on].set(c, 'hit');
      g.last = { by, c, res: 'hit' };
      if (cells(ship).every(k => marks[on].has(k))) {
        cells(ship).forEach(k => marks[on].set(k, 'sunk'));
        around(ship).forEach(k => { if (!marks[on].has(k)) marks[on].set(k, 'near'); });
        g.last.res = 'sunk';
        if (--left[on] === 0) g.winner = by;
      }
    }
  }
  if (g.winner == null && (quit[0] || quit[1])) { g.winner = quit[0] ? 1 : 0; g.byQuit = true; }
  return g;
}

const name = c => LETTERS[c % N] + (Math.floor(c / N) + 1);

window.SEA = { N, LENS, LETTERS, cells, around, fits, random, valid, rotate, replay, name };
}

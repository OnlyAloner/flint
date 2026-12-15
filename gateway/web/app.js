// Flint trading terminal: WebSocket feed → in-memory market state → dirty-panel rendering.
// Contract: gateway/README.md ("WebSocket feed", "REST").

import { fmtPx, fmtInt, fmtQty, fmtNs, fmtClock, fmtPct } from './fmt.js';
import { drawPrice, drawDepth, drawSpark } from './charts.js';

const LEVELS = 20;
const MAX_CANDLES = 7200;   // 2 h of 1-s candles per symbol
const MAX_TRADES = 200;
const MAX_STATS = 120;
const MAX_FILLS = 200;
const TAPE_ROWS = 60;

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const store = {
  get(k, d) { try { return localStorage.getItem(k) ?? d; } catch { return d; } },
  set(k, v) { try { localStorage.setItem(k, v); } catch { /* private mode */ } },
};

// ---------------------------------------------------------------- state

const S = {
  conn: 'connecting',      // connecting | live | offline
  engine: null,            // true | false | null (unknown)
  symbols: [],
  sym: new Map(),          // id → {id,name,tick,dp,mid}
  cur: null,               // selected symbol id
  books: new Map(),        // id → {bids:Map(p→[q,o]), asks:Map, sb, sa}
  trades: new Map(),       // id → [trade] oldest first
  candles: new Map(),      // id → [[t,o,h,l,c,v]] oldest first
  last: new Map(),         // id → {p, up}
  stats: null,
  statsHist: [],
  you: null,               // {id}
  orders: new Map(),       // ref → order
  fills: [],               // newest first
  limits: null,
  agg: +store.get('flint.agg', '1') || 1,
  spacing: 8,
  hoverPrice: null,
  hoverDepth: null,
};
const F = { side: 'B', type: 'limit', sym: null, busy: false };

const dirty = new Set();
const mark = (...p) => { for (const x of p) dirty.add(x); };
const ALL = ['tabs', 'book', 'chart', 'depth', 'tape', 'engine', 'mine', 'form', 'status'];

// flashes for the visible book: side → Map(price → 'up'|'dn')
const flashes = { bids: new Map(), asks: new Map() };

const curSym = () => S.sym.get(S.cur) || null;

// ---------------------------------------------------------------- book helpers

function newBook() { return { bids: new Map(), asks: new Map(), sb: null, sa: null }; }

function bookSide(book, side) {
  const key = side === 'bids' ? 'sb' : 'sa';
  if (book[key]) return book[key];
  const arr = [];
  for (const [p, v] of book[side]) arr.push([p, v[0], v[1]]);
  arr.sort(side === 'bids' ? (a, b) => b[0] - a[0] : (a, b) => a[0] - b[0]);
  if (arr.length > LEVELS) arr.length = LEVELS;
  book[key] = arr;
  return arr;
}

function applyBook(id, upd, flash) {
  let book = S.books.get(id);
  if (!book) { book = newBook(); S.books.set(id, book); }
  for (const side of ['bids', 'asks']) {
    const lv = upd[side];
    if (!lv || !lv.length) continue;
    const m = book[side];
    for (const [p, q, o] of lv) {
      const prev = m.get(p);
      if (q > 0) m.set(p, [q, o]); else m.delete(p);
      if (flash && id === S.cur && q > 0) flashes[side].set(p, !prev || q > prev[0] ? 'up' : 'dn');
    }
    book[side === 'bids' ? 'sb' : 'sa'] = null;
  }
}

function bestMid(id) {
  const b = S.books.get(id);
  if (!b) return null;
  const bb = bookSide(b, 'bids')[0], ba = bookSide(b, 'asks')[0];
  if (bb && ba) return (bb[0] + ba[0]) / 2;
  return bb ? bb[0] : ba ? ba[0] : null;
}

function setLast(id, p) {
  const prev = S.last.get(id);
  S.last.set(id, { p, up: prev ? (p > prev.p ? true : p < prev.p ? false : prev.up) : true });
}

function upsertCandle(arr, c) {
  const n = arr.length;
  if (!n || c[0] > arr[n - 1][0]) { arr.push(c); if (arr.length > MAX_CANDLES) arr.splice(0, arr.length - MAX_CANDLES); return; }
  for (let i = n - 1; i >= 0; i--) {
    if (arr[i][0] === c[0]) { arr[i] = c; return; }
    if (arr[i][0] < c[0]) { arr.splice(i + 1, 0, c); return; }
  }
  arr.unshift(c);
}

// ---------------------------------------------------------------- feed handlers

function onSnapshot(m) {
  S.symbols = Array.isArray(m.symbols) ? m.symbols : [];
  S.sym = new Map(S.symbols.map((s) => [s.id, s]));
  S.books.clear(); S.trades.clear(); S.candles.clear(); S.last.clear();
  flashes.bids.clear(); flashes.asks.clear();
  for (const s of S.symbols) { S.books.set(s.id, newBook()); S.trades.set(s.id, []); S.candles.set(s.id, []); }

  for (const [k, b] of Object.entries(m.books || {})) applyBook(+k, b, false);
  for (const [k, arr] of Object.entries(m.candles || {})) {
    if (Array.isArray(arr)) S.candles.set(+k, arr.slice(-MAX_CANDLES));
  }
  for (const s of S.symbols) {
    const c = S.candles.get(s.id);
    if (c && c.length) setLast(s.id, c[c.length - 1][4]);
  }
  for (const t of m.trades || []) {
    const arr = S.trades.get(t.sym);
    if (!arr) continue;
    arr.push(t);
    setLast(t.sym, t.p);
  }
  for (const arr of S.trades.values()) if (arr.length > MAX_TRADES) arr.splice(0, arr.length - MAX_TRADES);

  S.stats = m.stats || null;
  S.statsHist = Array.isArray(m.statsHist) ? m.statsHist.slice(-MAX_STATS) : [];
  if (S.stats && (!S.statsHist.length || S.statsHist[S.statsHist.length - 1].ts !== S.stats.ts)) S.statsHist.push(S.stats);

  S.you = m.you && m.you.id ? { id: m.you.id } : null;
  S.orders = new Map();
  for (const o of (m.you && m.you.orders) || []) S.orders.set(o.ref, o);
  S.fills = ((m.you && m.you.fills) || []).slice().sort((a, b) => b.ts - a.ts).slice(0, MAX_FILLS);
  S.limits = m.limits || null;
  S.engine = m.engine ? !!m.engine.connected : null;

  // keep the selected symbol across snapshots if it still exists
  if (!S.sym.has(S.cur)) {
    const want = (location.hash.slice(1) || store.get('flint.sym', '')).toUpperCase();
    const hit = S.symbols.find((s) => s.name.toUpperCase() === want);
    S.cur = hit ? hit.id : S.symbols.length ? S.symbols[0].id : null;
  }
  buildTabs();
  if (F.sym !== S.cur) prefillPrice();
  document.body.classList.remove('booting');
  mark(...ALL);
}

function onDelta(m) {
  if (m.books) {
    for (const [k, b] of Object.entries(m.books)) {
      applyBook(+k, b, true);
      if (+k === S.cur) mark('book', 'depth', 'form');
    }
  }
  if (m.trades && m.trades.length) {
    for (const t of m.trades) {
      const arr = S.trades.get(t.sym);
      if (!arr) continue;
      t._n = true;
      arr.push(t);
      if (arr.length > MAX_TRADES) arr.splice(0, arr.length - MAX_TRADES);
      setLast(t.sym, t.p);
      if (t.sym === S.cur) mark('tape', 'book', 'chart');
    }
    mark('tabs');
  }
  if (m.candles) {
    for (const [k, arr] of Object.entries(m.candles)) {
      let c = S.candles.get(+k);
      if (!c) { c = []; S.candles.set(+k, c); }
      for (const x of arr) upsertCandle(c, x);
      if (+k === S.cur) mark('chart');
    }
    mark('tabs');
  }
  if (m.stats) {
    S.stats = m.stats;
    S.statsHist.push(m.stats);
    if (S.statsHist.length > MAX_STATS) S.statsHist.splice(0, S.statsHist.length - MAX_STATS);
    mark('engine');
  }
}

function onOrderEvent(m) {
  const o = m.order;
  if (o && o.ref != null) {
    const prev = S.orders.get(o.ref);
    S.orders.set(o.ref, prev ? Object.assign({}, prev, o, { _local: false }) : o);
  }
  const sym = o ? S.sym.get(o.sym) : null;
  const tag = o ? `#${o.ref}` : '';
  switch (m.ev) {
    case 'fill':
      if (m.fill) {
        S.fills.unshift(m.fill);
        if (S.fills.length > MAX_FILLS) S.fills.length = MAX_FILLS;
        const f = m.fill;
        const px = f.n > 1 ? `avg ${fmtPx(S.sym.get(f.sym), f.avg, true)} in ${fmtInt(f.n)} fills` : fmtPx(S.sym.get(f.sym), f.price);
        formMsg(`${tag} filled ${fmtInt(f.qty)} @ ${px} (${f.liq})`, 'ok');
      }
      break;
    case 'reject':
      formMsg(`${tag} rejected${m.reason ? ': ' + m.reason : ''}`, 'err');
      break;
    case 'cancelled':
      mineMsg(`${tag} cancelled${m.reason ? ': ' + m.reason : ''}`);
      break;
    case 'ack':
      if (o && o.status === 'open') formMsg(`${tag} resting · ${o.side === 'B' ? 'buy' : 'sell'} ${fmtInt(o.leaves)} ${sym ? sym.name : ''} @ ${fmtPx(sym, o.price)}`, 'ok');
      break;
    default: break;
  }
  mark('mine', 'book', 'chart', 'form');
}

function setEngine(up) {
  S.engine = up;
  mark('status');
}

function handle(m) {
  switch (m.t) {
    case 'snapshot': onSnapshot(m); break;
    case 'delta': onDelta(m); break;
    case 'order': onOrderEvent(m); break;
    case 'engine': setEngine(!!m.connected); break;
    default: break;
  }
}

// ---------------------------------------------------------------- websocket

let ws = null, backoff = 0, retryTimer = 0, retryAt = 0;

function connect() {
  clearTimeout(retryTimer);
  S.conn = 'connecting'; mark('status', 'form');
  const url = `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`;
  let sock;
  try { sock = new WebSocket(url); } catch { scheduleRetry(); return; }
  ws = sock;
  sock.onopen = () => { backoff = 0; S.conn = 'live'; mark('status', 'form'); };
  sock.onmessage = (e) => {
    let m;
    try { m = JSON.parse(e.data); } catch { return; }
    if (m && typeof m === 'object') handle(m);
  };
  sock.onclose = () => {
    if (ws !== sock) return;
    ws = null;
    S.you = null;           // orders die with the socket; next snapshot brings a new visitor
    for (const o of S.orders.values()) if (o.status === 'open' || o.status === 'pending') o.status = 'cancelled';
    S.conn = 'offline';
    mark('status', 'form', 'mine', 'book', 'chart');
    scheduleRetry();
  };
  sock.onerror = () => { /* close follows */ };
}

function scheduleRetry() {
  const d = Math.min(15000, 500 * 2 ** backoff) * (0.75 + Math.random() * 0.5);
  backoff = Math.min(backoff + 1, 8);
  retryAt = Date.now() + d;
  retryTimer = setTimeout(connect, d);
}

document.addEventListener('visibilitychange', () => {
  if (!document.hidden && S.conn === 'offline') connect();
});

// ---------------------------------------------------------------- tabs

const tabEls = new Map();

function buildTabs() {
  const nav = $('tabs');
  nav.textContent = '';
  tabEls.clear();
  for (const s of S.symbols) {
    const b = document.createElement('button');
    b.className = 'tab';
    b.type = 'button';
    b.title = 'Change over the last 15 minutes';
    b.innerHTML = '<span class="tab-n"></span><span class="tab-c"></span><span class="tab-px"></span>';
    b.querySelector('.tab-n').textContent = s.name;
    b.addEventListener('click', () => selectSym(s.id));
    nav.appendChild(b);
    tabEls.set(s.id, { b, c: b.querySelector('.tab-c'), px: b.querySelector('.tab-px'), k: '' });
  }
}

function changeOf(id) {
  const c = S.candles.get(id), l = S.last.get(id);
  if (!c || !c.length || !l) return null;
  const now = c[c.length - 1][0];
  let ref = c[0][1];
  for (let i = c.length - 1; i >= 0; i--) { if (now - c[i][0] > 900) break; ref = c[i][1]; }
  return ref ? (l.p - ref) / ref : null;
}

function renderTabs() {
  for (const s of S.symbols) {
    const t = tabEls.get(s.id);
    if (!t) continue;
    const l = S.last.get(s.id);
    const ch = changeOf(s.id);
    const pxs = l ? fmtPx(s, l.p) : fmtPx(s, s.mid);
    const k = `${pxs}|${l && l.up}|${ch}|${s.id === S.cur}`;
    if (k === t.k) continue;
    t.k = k;
    t.b.classList.toggle('on', s.id === S.cur);
    t.b.setAttribute('aria-pressed', s.id === S.cur);
    t.px.textContent = pxs;
    t.px.className = 'tab-px ' + (l ? (l.up ? 'up' : 'down') : '');
    t.c.textContent = ch == null ? '' : fmtPct(ch);
    t.c.className = 'tab-c ' + (ch > 0 ? 'up' : ch < 0 ? 'down' : '');
  }
}

function selectSym(id) {
  if (id === S.cur || !S.sym.has(id)) return;
  S.cur = id;
  const s = S.sym.get(id);
  store.set('flint.sym', s.name);
  history.replaceState(null, '', '#' + s.name);
  flashes.bids.clear(); flashes.asks.clear();
  S.hoverPrice = null; S.hoverDepth = null;
  prefillPrice();
  formMsg('');
  mark(...ALL);
}

// ---------------------------------------------------------------- order book

function makeRows(container, side) {
  const rows = [];
  for (let i = 0; i < LEVELS; i++) {
    const el = document.createElement('div');
    el.className = 'lv' + (i >= 10 ? ' far' : '');
    el.innerHTML = '<i class="cb"></i><i class="sb"></i><i class="fl"></i><span class="p"></span><span class="q"></span><span class="c"></span>';
    const r = { el, side, price: null, k: '', cbS: '', sbS: '' };
    [r.cb, r.sb, r.fl] = el.querySelectorAll('i');
    [r.p, r.q, r.c] = el.querySelectorAll('span');
    el.addEventListener('click', () => { if (r.price != null) pickPrice(r.price); });
    container.appendChild(el);
    rows.push(r);
  }
  return rows;
}
const askRows = makeRows($('asks'), 'asks');
const bidRows = makeRows($('bids'), 'bids');

function fillRows(rows, levels, sym, maxCum, maxQ, mine, fl) {
  let cum = 0;
  for (let i = 0; i < LEVELS; i++) {
    const r = rows[i], lv = levels[i];
    if (!lv) {
      if (r.k !== '') {
        r.k = ''; r.price = null;
        r.p.textContent = r.q.textContent = r.c.textContent = '';
        r.cb.style.transform = r.sb.style.transform = 'scaleX(0)';
        r.cbS = r.sbS = '';
        r.el.classList.remove('mine');
        if (r.fl.getAnimations) for (const a of r.fl.getAnimations()) a.cancel();
      }
      continue;
    }
    cum += lv[1];
    r.price = lv[0];
    const k = `${lv[0]}|${lv[1]}|${cum}`;
    if (k !== r.k) {
      r.k = k;
      r.p.textContent = fmtPx(sym, lv[0]);
      r.q.textContent = fmtQty(lv[1]);
      r.c.textContent = fmtQty(cum, cum >= 1e5);
      const cbS = `scaleX(${(cum / maxCum).toFixed(4)})`;
      const sbS = `scaleX(${(lv[1] / maxQ).toFixed(4)})`;
      if (cbS !== r.cbS) { r.cb.style.transform = cbS; r.cbS = cbS; }
      if (sbS !== r.sbS) { r.sb.style.transform = sbS; r.sbS = sbS; }
    }
    r.el.classList.toggle('mine', mine.has(lv[0]));
    const f = fl.get(lv[0]);
    if (f && r.fl.animate) {
      r.fl.className = f === 'dn' ? 'fl dn' : 'fl';
      r.fl.animate([{ opacity: 0.75 }, { opacity: 0 }], { duration: 450, easing: 'ease-out' });
    }
  }
}

function renderBook() {
  const sym = curSym();
  const book = S.books.get(S.cur);
  const bids = book ? bookSide(book, 'bids') : [];
  const asks = book ? bookSide(book, 'asks') : [];
  let cb = 0, ca = 0, maxQ = 1;
  for (const l of bids) { cb += l[1]; if (l[1] > maxQ) maxQ = l[1]; }
  for (const l of asks) { ca += l[1]; if (l[1] > maxQ) maxQ = l[1]; }
  const maxCum = Math.max(cb, ca, 1);
  const myB = new Set(), myS = new Set();
  for (const o of S.orders.values()) {
    if (o.sym === S.cur && o.type === 'limit' && (o.status === 'open' || o.status === 'pending')) (o.side === 'B' ? myB : myS).add(o.price);
  }
  fillRows(askRows, asks, sym, maxCum, maxQ, myS, flashes.asks);
  fillRows(bidRows, bids, sym, maxCum, maxQ, myB, flashes.bids);
  flashes.bids.clear(); flashes.asks.clear();

  const l = S.last.get(S.cur);
  const lastEl = $('lm-last');
  lastEl.textContent = l ? `${fmtPx(sym, l.p)} ${l.up ? '▲' : '▼'}` : '—';
  lastEl.className = 'lm-last ' + (l ? (l.up ? 'up' : 'down') : '');
  if (bids.length && asks.length) {
    const mid = (bids[0][0] + asks[0][0]) / 2;
    const spr = asks[0][0] - bids[0][0];
    $('lm-mid').textContent = fmtPx(sym, mid, true);
    $('lm-spread').textContent = `${fmtPx(sym, spr)} · ${(spr / mid * 1e4).toFixed(1)} bp`;
  } else {
    $('lm-mid').textContent = '—';
    $('lm-spread').textContent = '—';
  }
  $('book-meta').textContent = cb + ca ? `bid ${fmtQty(cb, true)} · ask ${fmtQty(ca, true)}` : '';
}

// ---------------------------------------------------------------- price chart

const cvPrice = $('cv-price');
let ohlcKey = '';

// your resting limit orders for a symbol, merged per side+price for the chart
function myOpenOrders(id) {
  const m = new Map();
  for (const o of S.orders.values()) {
    if (o.sym !== id || o.type !== 'limit' || (o.status !== 'open' && o.status !== 'pending')) continue;
    const k = o.side + o.price;
    const x = m.get(k);
    if (x) { x.leaves += o.leaves; x.n++; } else m.set(k, { side: o.side, price: o.price, leaves: o.leaves, n: 1 });
  }
  return [...m.values()];
}

function renderChart() {
  const sym = curSym();
  const candles = S.candles.get(S.cur) || [];
  const l = S.last.get(S.cur);
  const res = drawPrice(cvPrice, {
    sym, candles, agg: S.agg, spacing: S.spacing,
    last: l ? l.p : null, lastUp: l ? l.up : true,
    orders: myOpenOrders(S.cur), hover: S.hoverPrice,
  });
  $('price-empty').hidden = candles.length > 0;
  const aggLabel = S.agg === 60 ? '1m' : S.agg + 's';
  $('chart-title').textContent = sym ? `${sym.name} · ${aggLabel}` : 'Price';
  const b = res && res.bar;
  let html = '';
  if (b && sym) {
    const cls = b[4] >= b[1] ? 'up' : 'down';
    const chg = b[1] ? (b[4] - b[1]) / b[1] : 0;
    html = `<span>${res.hovering ? fmtClock(b[0] * 1000) : ''}</span>` +
      `<span>O<b class="${cls}">${fmtPx(sym, b[1])}</b></span><span>H<b class="${cls}">${fmtPx(sym, b[2])}</b></span>` +
      `<span>L<b class="${cls}">${fmtPx(sym, b[3])}</b></span><span>C<b class="${cls}">${fmtPx(sym, b[4])}</b></span>` +
      `<span>Δ<b class="${cls}">${fmtPct(chg)}</b></span><span>V<b>${fmtQty(b[5], true)}</b></span>`;
  }
  if (html !== ohlcKey) { $('ohlc').innerHTML = html; ohlcKey = html; }
}

function relPos(e, el) {
  const r = el.getBoundingClientRect();
  return { x: e.clientX - r.left, y: e.clientY - r.top };
}
cvPrice.addEventListener('pointermove', (e) => { S.hoverPrice = relPos(e, cvPrice); mark('chart'); });
cvPrice.addEventListener('pointerleave', () => { S.hoverPrice = null; mark('chart'); });
cvPrice.addEventListener('wheel', (e) => {
  e.preventDefault();
  const f = e.deltaY < 0 ? 1.15 : 1 / 1.15;
  S.spacing = Math.max(2, Math.min(32, S.spacing * f));
  mark('chart');
}, { passive: false });
cvPrice.addEventListener('dblclick', () => { S.spacing = 8; mark('chart'); });

const aggSeg = $('agg');
function syncAgg() {
  for (const b of aggSeg.querySelectorAll('button')) b.classList.toggle('on', +b.dataset.agg === S.agg);
}
aggSeg.addEventListener('click', (e) => {
  const b = e.target.closest('button');
  if (!b) return;
  S.agg = +b.dataset.agg;
  store.set('flint.agg', String(S.agg));
  syncAgg();
  mark('chart');
});
if (![1, 5, 15, 60].includes(S.agg)) S.agg = 1;
syncAgg();

// ---------------------------------------------------------------- depth chart

const cvDepth = $('cv-depth');
function renderDepth() {
  const book = S.books.get(S.cur);
  const sym = curSym();
  drawDepth(cvDepth, {
    sym,
    bids: book ? bookSide(book, 'bids') : [],
    asks: book ? bookSide(book, 'asks') : [],
    hover: S.hoverDepth,
  });
  const bids = book ? bookSide(book, 'bids') : [], asks = book ? bookSide(book, 'asks') : [];
  let cb = 0, ca = 0;
  for (const l of bids) cb += l[1];
  for (const l of asks) ca += l[1];
  $('depth-meta').textContent = cb + ca ? `imbalance ${((cb - ca) / (cb + ca) * 100).toFixed(0)}%` : '';
}
cvDepth.addEventListener('pointermove', (e) => { S.hoverDepth = relPos(e, cvDepth); mark('depth'); });
cvDepth.addEventListener('pointerleave', () => { S.hoverDepth = null; mark('depth'); });

// ---------------------------------------------------------------- trades tape

function renderTape() {
  const sym = curSym();
  const arr = S.trades.get(S.cur) || [];
  const n = Math.min(arr.length, TAPE_ROWS);
  let sum = 0;
  for (let i = arr.length - n; i < arr.length; i++) sum += arr[i].q;
  const big = n ? (sum / n) * 3 : Infinity;
  let html = '';
  for (let i = arr.length - 1; i >= arr.length - n; i--) {
    const t = arr[i];
    const side = t.side === 'S' ? 'S' : 'B';
    html += `<div class="tr ${side}${t._n ? ' new' : ''}${t.q >= big ? ' big' : ''}"><span>${fmtPx(sym, t.p)}</span><span>${fmtQty(t.q)}</span><span>${fmtClock(t.ts)}</span></div>`;
    t._n = false;
  }
  $('tape').innerHTML = html || '<div class="mine-empty">No trades yet</div>';
  // volume over the last 60 s (relative to the newest trade, so clock skew doesn't matter)
  if (arr.length) {
    const tEnd = arr[arr.length - 1].ts;
    let v = 0, c = 0;
    for (let i = arr.length - 1; i >= 0 && tEnd - arr[i].ts <= 60000; i--) { v += arr[i].q; c++; }
    $('tape-meta').textContent = `${c >= MAX_TRADES ? '>' : ''}${c} / 60s · vol ${fmtQty(v, true)}`;
  } else {
    $('tape-meta').textContent = '';
  }
}

// ---------------------------------------------------------------- engine stats

const spP99 = $('sp-p99'), spRate = $('sp-rate');
function renderEngine() {
  const st = S.stats;
  $('e-rate').textContent = st ? fmtQty(st.msgsSec) : '—';
  $('e-p50').textContent = st ? fmtNs(st.p50) : '—';
  $('e-p99').textContent = st ? fmtNs(st.p99) : '—';
  $('e-p999').textContent = st ? fmtNs(st.p999) : '—';
  $('e-max').textContent = st ? fmtNs(st.max) : '—';
  $('e-rest').textContent = st ? fmtInt(st.resting) : '—';
  $('e-sess').textContent = st ? fmtInt(st.sessions) : '—';
  $('e-trades').textContent = st ? fmtQty(st.tradesTotal, st.tradesTotal >= 1e6) : '—';
  $('e-p99').classList.add('hot');
  const h = S.statsHist;
  drawSpark(spP99, h.map((x) => x.p99), 'rgba(255,154,60,', '#ff9a3c');
  drawSpark(spRate, h.map((x) => x.msgsSec), 'rgba(90,169,255,', '#5aa9ff');
  $('sp-p99-v').textContent = st ? fmtNs(st.p99) : '';
  $('sp-rate-v').textContent = st ? `${fmtQty(st.msgsSec, true)}/s` : '';
  $('engine-meta').textContent = st ? `${fmtQty(st.msgsTotal, true)} msgs total` : 'waiting for stats';
}

// ---------------------------------------------------------------- status / banner

let titleAt = 0;
function renderStatus() {
  const c = $('conn');
  c.dataset.state = S.conn;
  c.querySelector('b').textContent = S.conn === 'live' ? 'Live' : S.conn === 'connecting' ? 'Connecting' : 'Offline';
  const pill = $('engine-pill');
  pill.className = 'pill' + (S.engine === false ? ' off' : S.engine == null || S.conn !== 'live' ? ' unk' : '');
  pill.textContent = S.engine === false ? 'ENGINE DOWN' : 'ENGINE';
  const banner = $('banner');
  let text = '';
  if (S.conn === 'offline') {
    const s = Math.max(0, Math.ceil((retryAt - Date.now()) / 1000));
    text = `Disconnected from the gateway. Reconnecting${s ? ` in ${s}s` : ''}…`;
  } else if (S.engine === false && S.conn === 'live') {
    text = 'Matching engine disconnected. Market data is paused while the gateway reconnects.';
  }
  banner.textContent = text;
  banner.hidden = !text;
  document.body.classList.toggle('stale', !!text);
}

function renderTitle() {
  const now = performance.now();
  if (now - titleAt < 1000) return;
  titleAt = now;
  const sym = curSym(), l = S.last.get(S.cur);
  document.title = sym && l ? `${fmtPx(sym, l.p)} ${sym.name} · Flint` : 'Flint · Exchange Terminal';
}

// ---------------------------------------------------------------- trade form

const inPrice = $('in-price'), inQty = $('in-qty'), submitBtn = $('submit');

function formMsg(text, kind = '') {
  const el = $('form-msg');
  el.textContent = text;
  el.className = 'msg' + (kind ? ' ' + kind : '');
}
function mineMsg(text, kind = '') {
  const el = $('mine-msg');
  el.textContent = text;
  el.className = 'msg msg-mine' + (kind ? ' ' + kind : '');
}

function prefillPrice() {
  const sym = curSym();
  F.sym = S.cur;
  if (!sym) return;
  const l = S.last.get(S.cur);
  const p = l ? l.p : Math.round(bestMid(S.cur) ?? sym.mid);
  if (p != null) inPrice.value = fmtPx(sym, p);
}

function pickPrice(p) {
  const sym = curSym();
  if (!sym) return;
  setType('limit');
  inPrice.value = fmtPx(sym, p);
  const fld = $('fld-price');
  if (fld.animate) fld.animate([{ borderColor: '#ff9a3c' }, { borderColor: '#242d39' }], { duration: 700, easing: 'ease-out' });
  mark('form');
}

function setSide(s) {
  F.side = s;
  for (const b of $('side').querySelectorAll('button')) b.classList.toggle('on', b.dataset.side === s);
  mark('form');
}
function setType(t) {
  F.type = t;
  for (const b of $('otype').querySelectorAll('button')) b.classList.toggle('on', b.dataset.type === t);
  mark('form');
}
$('side').addEventListener('click', (e) => { const b = e.target.closest('button'); if (b) setSide(b.dataset.side); });
$('otype').addEventListener('click', (e) => { const b = e.target.closest('button'); if (b) setType(b.dataset.type); });
$('quick').addEventListener('click', (e) => { const b = e.target.closest('button'); if (b) { inQty.value = b.dataset.q; mark('form'); } });
for (const b of document.querySelectorAll('.step')) {
  b.addEventListener('click', () => {
    const sym = curSym();
    if (!sym || F.type === 'market') return;
    const v = parseFloat(inPrice.value);
    const t = isFinite(v) ? Math.round(v / sym.tick) : Math.round(bestMid(S.cur) ?? sym.mid);
    inPrice.value = fmtPx(sym, Math.max(1, t + +b.dataset.step));
    mark('form');
  });
}
inPrice.addEventListener('input', () => mark('form'));
inQty.addEventListener('input', () => mark('form'));

function parseOrder() {
  const sym = curSym();
  if (!sym) return { err: 'No symbol selected.' };
  const qty = Number(inQty.value.trim());
  const maxQty = S.limits && S.limits.maxQty;
  if (!Number.isInteger(qty) || qty < 1) return { err: 'Quantity must be a whole number of lots.' };
  if (maxQty && qty > maxQty) return { err: `Max quantity is ${fmtInt(maxQty)} lots.` };
  const o = { sym: sym.id, side: F.side, type: F.type, qty };
  if (F.type === 'limit') {
    const v = Number(inPrice.value.trim());
    if (!inPrice.value.trim() || !isFinite(v) || v <= 0) return { err: 'Enter a limit price.' };
    const ticks = Math.round(v / sym.tick);
    if (Math.abs(v / sym.tick - ticks) > 1e-6) return { err: `Price must be a multiple of ${sym.tick.toFixed(sym.dp)}.` };
    o.price = ticks;
  }
  return { o };
}

function renderForm() {
  const sym = curSym();
  $('trade-sym').textContent = sym ? sym.name : '';
  $('fld-price').classList.toggle('disabled', F.type === 'market');
  inPrice.disabled = F.type === 'market';
  const { o } = parseOrder();
  const sideWord = F.side === 'B' ? 'Buy' : 'Sell';
  submitBtn.className = 'submit ' + (F.side === 'B' ? 'buy' : 'sell');
  submitBtn.textContent = sym ? `${sideWord} ${o ? fmtInt(o.qty) + ' ' : ''}${sym.name}${F.type === 'market' ? ' at market' : ''}` : sideWord;
  submitBtn.disabled = F.busy || S.conn !== 'live' || !S.you;
  // notional
  let est = '—';
  if (o && sym) {
    if (F.type === 'limit') est = (o.price * sym.tick * o.qty).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    else {
      const book = S.books.get(S.cur);
      const lv = book && bookSide(book, F.side === 'B' ? 'asks' : 'bids')[0];
      if (lv) est = '≈ ' + (lv[0] * sym.tick * o.qty).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    }
  }
  $('est').textContent = est;
  const L = S.limits;
  let open = 0;
  for (const x of S.orders.values()) if (x.status === 'open' || x.status === 'pending') open++;
  const parts = [];
  if (L) {
    parts.push(`<span>open ${open}/${L.maxOpen}</span>`, `<span>max ${fmtInt(L.maxQty)} lots</span>`);
    if (L.band) parts.push(`<span>band ±${+(L.band * 100).toFixed(1)}%</span>`);
    if (L.rate) parts.push(`<span>${L.rate} orders/s</span>`);
  }
  parts.push('<span>orders cancel on disconnect</span>');
  $('limits').innerHTML = parts.join('');
  $('visitor').textContent = S.you ? `session ${String(S.you.id).slice(0, 6)}` : '';
}

async function post(path, body) {
  const r = await fetch(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Flint-Visitor': S.you ? S.you.id : '' },
    body: JSON.stringify(body),
  });
  let j = null;
  try { j = await r.json(); } catch { /* non-JSON error */ }
  const cap = (x) => x.charAt(0).toUpperCase() + x.slice(1);
  if (r.status === 429) throw new Error(j && j.error ? cap(j.error) : `Rate limited (max ${S.limits ? S.limits.rate : '?'} orders/s). Slow down.`);
  if (!r.ok || !j || j.ok === false) throw new Error(j && j.error ? cap(j.error) : `Request failed (HTTP ${r.status}).`);
  return j;
}

$('form').addEventListener('submit', async (e) => {
  e.preventDefault();
  if (F.busy) return;
  if (S.conn !== 'live' || !S.you) { formMsg('Not connected to the gateway.', 'err'); return; }
  if (S.engine === false) { formMsg('Engine is offline; try again in a moment.', 'err'); return; }
  const { o, err } = parseOrder();
  if (err) { formMsg(err, 'err'); return; }
  F.busy = true; mark('form');
  try {
    const j = await post('/api/order', o);
    const sym = S.sym.get(o.sym);
    if (j.ref != null && !S.orders.has(j.ref)) {
      S.orders.set(j.ref, { ref: j.ref, id: '', sym: o.sym, side: o.side, type: o.type, price: o.price ?? 0, qty: o.qty, leaves: o.qty, status: 'pending', ts: Date.now(), _local: true });
      mark('mine', 'book', 'chart');
    }
    const cur = S.orders.get(j.ref);
    if (!cur || cur.status === 'pending') formMsg(`#${j.ref} sent · ${o.side === 'B' ? 'buy' : 'sell'} ${fmtInt(o.qty)} ${sym.name}${o.type === 'limit' ? ' @ ' + fmtPx(sym, o.price) : ' at market'}`, 'ok');
  } catch (ex) {
    formMsg(ex.message || 'Request failed.', 'err');
  } finally {
    F.busy = false; mark('form');
  }
});

// ---------------------------------------------------------------- your orders / fills

let mineTab = 'open';
$('mine-tabs').addEventListener('click', (e) => {
  const b = e.target.closest('button');
  if (!b) return;
  mineTab = b.dataset.tab;
  for (const x of $('mine-tabs').querySelectorAll('button')) x.classList.toggle('on', x === b);
  mark('mine');
});

$('mine').addEventListener('click', async (e) => {
  const b = e.target.closest('button.x');
  if (!b || b.disabled) return;
  const id = b.dataset.id;
  b.disabled = true;
  try {
    await post('/api/cancel', { id });
  } catch (ex) {
    mineMsg(ex.message || 'Cancel failed.', 'err');
    b.disabled = false;
  }
});

const MINE_HEAD = {
  open: ['Sym', 'Side', 'Price', 'Left/Qty', 'Status', ''],
  fills: ['Time', 'Sym', 'Side', 'Price', 'Qty', ''],
  hist: ['Sym', 'Side', 'Price', 'Filled', 'Status'],
};

function renderMine() {
  const open = [], done = [];
  for (const o of S.orders.values()) (o.status === 'open' || o.status === 'pending' ? open : done).push(o);
  open.sort((a, b) => b.ts - a.ts);
  done.sort((a, b) => b.ts - a.ts);
  $('n-open').textContent = open.length;
  $('n-fills').textContent = S.fills.length;
  const panel = document.querySelector('.p-mine');
  panel.classList.toggle('t-fills', mineTab === 'fills');
  panel.classList.toggle('t-hist', mineTab === 'hist');
  $('mine-head').innerHTML = MINE_HEAD[mineTab].map((h) => `<span>${h}</span>`).join('');
  const nm = (id) => { const s = S.sym.get(id); return s ? esc(s.name) : String(id); };
  const sd = (s) => `<span class="sd ${s === 'B' ? 'up' : 'down'}">${s === 'B' ? 'B' : 'S'}</span>`;
  const prc = (o) => (o.type === 'market' ? 'MKT' : fmtPx(S.sym.get(o.sym), o.price));
  let html = '';
  if (mineTab === 'open') {
    for (const o of open) {
      html += `<div class="mr"><span>${nm(o.sym)}</span>${sd(o.side)}<span>${prc(o)}</span>` +
        `<span>${fmtInt(o.leaves)} / ${fmtInt(o.qty)}</span><span class="st ${esc(o.status)}">${esc(o.status)}</span>` +
        `<button class="x" title="Cancel" aria-label="Cancel order ${esc(o.ref)}" data-id="${esc(o.id || '')}"${o.id ? '' : ' disabled'}>×</button></div>`;
    }
    if (!open.length) html = `<div class="mine-empty">${S.you ? 'No open orders. Place one from the Trade panel.' : 'Connect to trade.'}</div>`;
  } else if (mineTab === 'fills') {
    for (const f of S.fills.slice(0, 100)) {
      html += `<div class="mr"><span>${fmtClock(f.ts)}</span><span>${nm(f.sym)}</span>${sd(f.side)}` +
        `<span title="${f.n > 1 ? esc(fmtInt(f.n) + ' fills, volume-weighted') : ''}">${fmtPx(S.sym.get(f.sym), f.avg || f.price, f.n > 1)}</span><span>${fmtInt(f.qty)}</span>` +
        `<span class="st" title="${f.liq === 'maker' ? 'Maker' : 'Taker'}">${f.liq === 'maker' ? 'M' : 'T'}</span></div>`;
    }
    if (!S.fills.length) html = '<div class="mine-empty">No fills yet.</div>';
  } else {
    const filled = new Map();
    for (const f of S.fills) filled.set(f.ref, (filled.get(f.ref) || 0) + f.qty);
    for (const o of done.slice(0, 100)) {
      html += `<div class="mr"><span>${nm(o.sym)}</span>${sd(o.side)}<span>${prc(o)}</span>` +
        `<span>${fmtInt(filled.get(o.ref) || 0)} / ${fmtInt(o.qty)}</span><span class="st ${esc(o.status)}">${esc(o.status)}</span></div>`;
    }
    if (!done.length) html = '<div class="mine-empty">No finished orders yet.</div>';
  }
  $('mine').innerHTML = html;
}

// ---------------------------------------------------------------- render loop

const RENDER = {
  status: renderStatus,
  tabs: renderTabs,
  book: renderBook,
  chart: renderChart,
  depth: renderDepth,
  tape: renderTape,
  engine: renderEngine,
  form: renderForm,
  mine: renderMine,
};

function frame() {
  requestAnimationFrame(frame);
  if (dirty.size) {
    const todo = [...dirty];
    dirty.clear();
    for (const p of todo) {
      try { RENDER[p](); } catch (err) { console.error(`render ${p}:`, err); }
    }
  }
  renderTitle();
}

// canvases redraw on resize (also covers devicePixelRatio changes via zoom)
const ro = new ResizeObserver((entries) => {
  for (const e of entries) {
    const t = e.target;
    if (t === cvPrice) mark('chart');
    else if (t === cvDepth) mark('depth');
    else mark('engine');
  }
});
ro.observe(cvPrice); ro.observe(cvDepth); ro.observe(spP99); ro.observe(spRate);
matchMedia(`(resolution: ${window.devicePixelRatio}dppx)`).addEventListener?.('change', () => mark('chart', 'depth', 'engine'));

// tick the reconnect countdown
setInterval(() => { if (S.conn === 'offline') mark('status'); }, 1000);

mark(...ALL);
requestAnimationFrame(frame);
connect();

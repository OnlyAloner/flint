// Canvas renderers: candlestick price chart, depth chart, sparklines.
// Pure drawing functions; all state lives in app.js.

import { fmtPx, fmtQty, fmtClock } from './fmt.js';

export const MONO = 'ui-monospace, "SF Mono", SFMono-Regular, "JetBrains Mono", Menlo, Consolas, "Liberation Mono", monospace';
const F_AXIS = `10.5px ${MONO}`;
const F_TAG = `600 10.5px ${MONO}`;

export const COL = {
  up: '#1fc98e',
  down: '#f2475d',
  upFill: 'rgba(31,201,142,',
  downFill: 'rgba(242,71,93,',
  grid: 'rgba(148,163,184,0.07)',
  axisText: '#6b7888',
  cross: 'rgba(200,210,225,0.35)',
  tagBg: '#2a3441',
  accent: '#ff9a3c',
  text: '#d5dde6',
};

// Size the backing store to the element's CSS size × devicePixelRatio.
export function fitCanvas(cv) {
  const dpr = Math.min(window.devicePixelRatio || 1, 3);
  const w = cv.clientWidth, h = cv.clientHeight;
  const W = Math.max(1, Math.round(w * dpr)), H = Math.max(1, Math.round(h * dpr));
  if (cv.width !== W || cv.height !== H) { cv.width = W; cv.height = H; }
  const ctx = cv.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return { ctx, w, h, dpr };
}

const px = (v) => Math.round(v) + 0.5; // crisp 1px lines

// "nice" step for an axis: 1, 2, 2.5, 5 × 10^k
function niceStep(raw) {
  const p = Math.pow(10, Math.floor(Math.log10(raw)));
  const n = raw / p;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p;
}

function tag(ctx, x, y, w, text, bg, fg) {
  ctx.fillStyle = bg;
  ctx.fillRect(x, Math.round(y - 8), w, 16);
  ctx.fillStyle = fg;
  ctx.textBaseline = 'middle';
  ctx.fillText(text, x + 5, Math.round(y) + 0.5);
}

// Aggregate 1-second candles [t,o,h,l,c,v] into `agg`-second bars, newest last,
// keeping only buckets >= fromT.
export function aggregate(candles, agg, fromT) {
  const out = [];
  let i = candles.length - 1;
  while (i >= 0 && candles[i][0] >= fromT) i--;
  for (i = i + 1; i < candles.length; i++) {
    const c = candles[i];
    const b = c[0] - (((c[0] % agg) + agg) % agg);
    const last = out[out.length - 1];
    if (last && last[0] === b) {
      if (c[2] > last[2]) last[2] = c[2];
      if (c[3] < last[3]) last[3] = c[3];
      last[4] = c[4];
      last[5] += c[5];
    } else {
      out.push([b, c[1], c[2], c[3], c[4], c[5]]);
    }
  }
  return out;
}

/**
 * Candlestick chart.
 * m = { sym, candles, agg, spacing, last, lastUp, orders:[{price,side,leaves}], hover:{x,y}|null }
 * returns { bar } — the hovered (or latest) bar for the OHLC readout.
 */
export function drawPrice(cv, m) {
  const { ctx, w, h } = fitCanvas(cv);
  if (w < 40 || h < 40) return { bar: null };
  const sym = m.sym;
  const axisW = 70, axisH = 22;
  const plotW = w - axisW, plotH = h - axisH;
  const volH = Math.max(18, Math.round(plotH * 0.17));
  const top = 10, priceBottom = plotH - volH - 8;
  const sp = m.spacing, agg = m.agg;
  const candles = m.candles;
  if (!sym) return { bar: null };

  ctx.font = F_AXIS;
  ctx.lineWidth = 1;

  const rightPad = sp * 4;
  const nVis = Math.ceil((plotW - rightPad) / sp) + 1;
  const tEnd = candles.length ? candles[candles.length - 1][0] - (((candles[candles.length - 1][0] % agg) + agg) % agg) : Math.floor(Date.now() / 1000);
  const tStart = tEnd - (nVis - 1) * agg;
  const bars = candles.length ? aggregate(candles, agg, tStart) : [];
  const xOf = (t) => plotW - rightPad - ((tEnd - t) / agg) * sp;

  // y range
  let lo = Infinity, hi = -Infinity, vMax = 0;
  for (const b of bars) {
    if (b[3] < lo) lo = b[3];
    if (b[2] > hi) hi = b[2];
    if (b[5] > vMax) vMax = b[5];
  }
  if (m.last != null) { lo = Math.min(lo, m.last); hi = Math.max(hi, m.last); }
  // keep your nearby resting orders in view (within 1% of last)
  if (m.orders && m.last != null) {
    for (const o of m.orders) {
      if (Math.abs(o.price - m.last) <= m.last * 0.01) { lo = Math.min(lo, o.price); hi = Math.max(hi, o.price); }
    }
  }
  if (!isFinite(lo)) { const c = m.last ?? sym.mid ?? 0; lo = c - 10; hi = c + 10; }
  const minRange = 8;
  if (hi - lo < minRange) { const c = (hi + lo) / 2; lo = c - minRange / 2; hi = c + minRange / 2; }
  const padY = (hi - lo) * 0.08;
  lo -= padY; hi += padY;
  const yOf = (p) => top + (hi - p) / (hi - lo) * (priceBottom - top);
  const pOf = (y) => hi - (y - top) / (priceBottom - top) * (hi - lo);

  // hover position (snapped to a bar), used to keep axis labels out from under the crosshair tags
  const hv = m.hover;
  const hvIn = !!(hv && hv.x >= 0 && hv.x <= plotW && hv.y >= 0 && hv.y <= plotH);
  const tH = hvIn ? tEnd - Math.round((plotW - rightPad - hv.x) / sp) * agg : 0;
  const hvX = hvIn ? xOf(tH) : -1e9;
  const hvY = hvIn && hv.y < plotH - volH ? hv.y : -1e9;

  // price grid + axis
  const tickSize = sym.tick;
  const rangeDisp = (hi - lo) * tickSize;
  let step = niceStep(rangeDisp / Math.max(2, (priceBottom - top) / 46));
  if (step < tickSize) step = tickSize;
  const stepT = step / tickSize;
  ctx.textBaseline = 'middle';
  ctx.textAlign = 'left';
  const yLast = m.last != null ? yOf(m.last) : -1e9;
  for (let p = Math.ceil(lo / stepT) * stepT; p <= hi; p += stepT) {
    const y = px(yOf(p));
    ctx.strokeStyle = COL.grid;
    ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(plotW, y); ctx.stroke();
    if (Math.abs(y - yLast) < 14 || Math.abs(y - hvY) < 14) continue; // a tag sits here
    ctx.fillStyle = COL.axisText;
    ctx.fillText(fmtPx(sym, Math.round(p)), plotW + 7, y);
  }

  // time grid + axis
  const steps = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200];
  let tStep = steps[steps.length - 1];
  for (const s of steps) { if (s >= agg && s % agg === 0 && (s / agg) * sp >= 74) { tStep = s; break; } }
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  for (let t = Math.ceil(tStart / tStep) * tStep; t <= tEnd + (rightPad / sp) * agg; t += tStep) {
    const x = px(xOf(t));
    if (x < 20 || x > plotW - 20) continue;
    ctx.strokeStyle = COL.grid;
    ctx.beginPath(); ctx.moveTo(x, top - 10); ctx.lineTo(x, plotH); ctx.stroke();
    ctx.fillStyle = COL.axisText;
    if (Math.abs(x - hvX) > 58) ctx.fillText(fmtClock(t * 1000, tStep < 60), x, plotH + axisH / 2 + 1);
  }

  // axis borders
  ctx.strokeStyle = 'rgba(148,163,184,0.14)';
  ctx.beginPath(); ctx.moveTo(px(plotW), 0); ctx.lineTo(px(plotW), plotH); ctx.lineTo(0, px(plotH)); ctx.stroke();

  // volume
  const volTop = plotH - volH;
  const bw = Math.max(1, Math.floor(sp * 0.68));
  if (vMax > 0) {
    for (const b of bars) {
      const x = Math.round(xOf(b[0]) - bw / 2);
      const vh = Math.max(1, Math.round((b[5] / vMax) * (volH - 2)));
      ctx.fillStyle = (b[4] >= b[1] ? COL.upFill : COL.downFill) + '0.28)';
      ctx.fillRect(x, plotH - vh, bw, vh);
    }
  }

  // candles
  ctx.save();
  ctx.beginPath(); ctx.rect(0, 0, plotW, volTop - 2); ctx.clip();
  for (const b of bars) {
    const x = xOf(b[0]);
    const up = b[4] >= b[1];
    const col = up ? COL.up : COL.down;
    ctx.fillStyle = col;
    ctx.strokeStyle = col;
    const xc = px(x);
    const yh = yOf(b[2]), yl = yOf(b[3]);
    if (bw >= 3) {
      ctx.beginPath(); ctx.moveTo(xc, Math.round(yh)); ctx.lineTo(xc, Math.round(yl)); ctx.stroke();
      const yo = yOf(b[1]), yc = yOf(b[4]);
      const y0 = Math.round(Math.min(yo, yc));
      const bh = Math.max(1, Math.round(Math.abs(yc - yo)));
      ctx.fillRect(Math.round(x - bw / 2), y0, bw, bh);
    } else {
      ctx.fillRect(Math.round(x - bw / 2), Math.round(yh), bw, Math.max(1, Math.round(yl - yh)));
    }
  }
  ctx.restore();

  // your resting orders (drawn over the candles so the tags stay readable)
  if (m.orders && m.orders.length) {
    ctx.textAlign = 'left';
    for (const o of m.orders) {
      if (o.price < lo || o.price > hi) continue;
      const y = px(yOf(o.price));
      ctx.setLineDash([2, 3]);
      ctx.strokeStyle = 'rgba(255,154,60,0.6)';
      ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(plotW, y); ctx.stroke();
      ctx.setLineDash([]);
      const label = `${o.side === 'B' ? 'BUY' : 'SELL'} ${fmtQty(o.leaves, true)}${o.n > 1 ? ` ×${o.n}` : ''}`;
      ctx.font = F_TAG;
      const tw = ctx.measureText(label).width + 10;
      tag(ctx, 4, y, tw, label, 'rgba(255,154,60,0.92)', '#1a0d00');
      ctx.font = F_AXIS;
    }
  }

  // last price line + tag
  if (m.last != null) {
    const y = px(yOf(m.last));
    const col = m.lastUp ? COL.up : COL.down;
    ctx.setLineDash([3, 3]);
    ctx.strokeStyle = col;
    ctx.globalAlpha = 0.7;
    ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(plotW, y); ctx.stroke();
    ctx.globalAlpha = 1;
    ctx.setLineDash([]);
    ctx.font = F_TAG;
    ctx.textAlign = 'left';
    tag(ctx, plotW + 1, y, axisW - 1, fmtPx(sym, m.last), col, '#05080b');
    ctx.font = F_AXIS;
  }

  // crosshair
  let hovered = null;
  if (hvIn) {
    hovered = bars.find((b) => b[0] === tH) || null;
    const xs = px(xOf(tH));
    ctx.strokeStyle = COL.cross;
    ctx.setLineDash([4, 4]);
    ctx.beginPath(); ctx.moveTo(xs, 0); ctx.lineTo(xs, plotH); ctx.stroke();
    if (hv.y < volTop) { ctx.beginPath(); ctx.moveTo(0, px(hv.y)); ctx.lineTo(plotW, px(hv.y)); ctx.stroke(); }
    ctx.setLineDash([]);
    ctx.textAlign = 'left';
    if (hv.y < volTop) tag(ctx, plotW + 1, hv.y, axisW - 1, fmtPx(sym, Math.round(pOf(hv.y))), COL.tagBg, COL.text);
    const tl = fmtClock(tH * 1000, true);
    const tw = ctx.measureText(tl).width + 10;
    const tx = Math.min(Math.max(0, xs - tw / 2), plotW - tw);
    ctx.fillStyle = COL.tagBg;
    ctx.fillRect(tx, plotH + 2, tw, 17);
    ctx.fillStyle = COL.text;
    ctx.textBaseline = 'middle';
    ctx.fillText(tl, tx + 5, plotH + 11);
  }
  return { bar: hovered || bars[bars.length - 1] || null, hovering: !!hovered };
}

/**
 * Depth chart. m = { sym, bids:[[p,q,o]...] best first, asks, hover:{x,y}|null }
 */
export function drawDepth(cv, m) {
  const { ctx, w, h } = fitCanvas(cv);
  const sym = m.sym;
  if (!sym || w < 40 || h < 40) return;
  const axisH = 20, top = 12;
  const plotH = h - axisH;
  ctx.font = F_AXIS;
  ctx.lineWidth = 1;
  const bids = m.bids, asks = m.asks;
  if (!bids.length && !asks.length) {
    ctx.fillStyle = COL.axisText; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
    ctx.fillText('Book is empty', w / 2, h / 2);
    return;
  }
  const bb = bids.length ? bids[0][0] : null, ba = asks.length ? asks[0][0] : null;
  const mid = bb != null && ba != null ? (bb + ba) / 2 : (bb ?? ba);
  const bidCum = [], askCum = [];
  let s = 0; for (const l of bids) { s += l[1]; bidCum.push(s); }
  s = 0; for (const l of asks) { s += l[1]; askCum.push(s); }
  const maxCum = Math.max(bidCum[bidCum.length - 1] || 0, askCum[askCum.length - 1] || 0, 1);
  let half = 0;
  if (bids.length) half = Math.max(half, mid - bids[bids.length - 1][0]);
  if (asks.length) half = Math.max(half, asks[asks.length - 1][0] - mid);
  half = Math.max(half * 1.04, 2);
  const lo = mid - half, hi = mid + half;
  const xOf = (p) => (p - lo) / (hi - lo) * w;
  const yMax = maxCum * 1.12;
  const yOf = (q) => plotH - (q / yMax) * (plotH - top);

  // grid (y)
  const qStep = niceStep(yMax / Math.max(2, plotH / 40));
  ctx.textBaseline = 'bottom';
  for (let q = qStep; q < yMax; q += qStep) {
    const y = px(yOf(q));
    ctx.strokeStyle = COL.grid;
    ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(w, y); ctx.stroke();
    ctx.fillStyle = COL.axisText; ctx.textAlign = 'left';
    ctx.fillText(fmtQty(q, true), 4, y - 1);
  }

  const side = (levels, cum, dir, rgb, stroke) => {
    if (!levels.length) return;
    ctx.beginPath();
    let x = xOf(levels[0][0]);
    ctx.moveTo(x, plotH);
    ctx.lineTo(x, yOf(cum[0]));
    for (let i = 1; i < levels.length; i++) {
      x = xOf(levels[i][0]);
      ctx.lineTo(x, yOf(cum[i - 1]));
      ctx.lineTo(x, yOf(cum[i]));
    }
    const edge = dir < 0 ? 0 : w;
    ctx.lineTo(edge, yOf(cum[cum.length - 1]));
    const g = ctx.createLinearGradient(0, top, 0, plotH);
    g.addColorStop(0, rgb + '0.32)');
    g.addColorStop(1, rgb + '0.04)');
    ctx.strokeStyle = stroke; ctx.lineWidth = 1.5;
    ctx.stroke();
    ctx.lineTo(edge, plotH);
    ctx.closePath();
    ctx.fillStyle = g; ctx.fill();
    ctx.lineWidth = 1;
  };
  side(bids, bidCum, -1, COL.upFill, COL.up);
  side(asks, askCum, 1, COL.downFill, COL.down);

  // mid line
  const xm = px(xOf(mid));
  ctx.strokeStyle = 'rgba(200,210,225,0.22)';
  ctx.setLineDash([3, 3]);
  ctx.beginPath(); ctx.moveTo(xm, top - 6); ctx.lineTo(xm, plotH); ctx.stroke();
  ctx.setLineDash([]);

  // x axis
  ctx.strokeStyle = 'rgba(148,163,184,0.14)';
  ctx.beginPath(); ctx.moveTo(0, px(plotH)); ctx.lineTo(w, px(plotH)); ctx.stroke();
  const rangeDisp = (hi - lo) * sym.tick;
  let step = niceStep(rangeDisp / Math.max(2, w / 90));
  if (step < sym.tick) step = sym.tick;
  const stepT = step / sym.tick;
  ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
  ctx.fillStyle = COL.axisText;
  for (let p = Math.ceil(lo / stepT) * stepT; p <= hi; p += stepT) {
    const x = xOf(p);
    if (x < 24 || x > w - 24) continue;
    ctx.fillText(fmtPx(sym, Math.round(p)), x, plotH + axisH / 2 + 1);
  }
  // mid label
  ctx.font = F_TAG;
  const ml = fmtPx(sym, mid, true);
  const mw = ctx.measureText(ml).width + 10;
  ctx.fillStyle = COL.tagBg;
  ctx.fillRect(Math.round(xm - mw / 2), 2, mw, 15);
  ctx.fillStyle = COL.text; ctx.fillText(ml, xm, 10);

  // hover
  const hv = m.hover;
  if (hv && hv.x >= 0 && hv.x <= w && hv.y <= plotH) {
    const p = lo + (hv.x / w) * (hi - lo);
    let cum = 0, isBid = p <= mid, col;
    if (isBid) { for (let i = 0; i < bids.length && bids[i][0] >= p; i++) cum = bidCum[i]; col = COL.up; }
    else { for (let i = 0; i < asks.length && asks[i][0] <= p; i++) cum = askCum[i]; col = COL.down; }
    const x = px(hv.x), y = yOf(cum);
    ctx.strokeStyle = COL.cross; ctx.setLineDash([4, 4]);
    ctx.beginPath(); ctx.moveTo(x, top); ctx.lineTo(x, plotH); ctx.stroke();
    ctx.setLineDash([]);
    if (cum > 0) {
      ctx.fillStyle = col; ctx.beginPath(); ctx.arc(hv.x, y, 3.5, 0, Math.PI * 2); ctx.fill();
    }
    ctx.font = F_TAG;
    const lines = [fmtPx(sym, Math.round(p)), `${isBid ? 'Bids' : 'Asks'} ${fmtQty(cum)}`];
    const bw = Math.max(...lines.map((l) => ctx.measureText(l).width)) + 14;
    const bx = hv.x + 10 + bw > w ? hv.x - 10 - bw : hv.x + 10;
    const by = Math.max(top, Math.min(plotH - 40, y - 20));
    ctx.fillStyle = 'rgba(16,21,28,0.94)';
    ctx.strokeStyle = 'rgba(148,163,184,0.25)';
    ctx.fillRect(bx, by, bw, 36); ctx.strokeRect(px(bx), px(by), Math.round(bw), 36);
    ctx.textAlign = 'left'; ctx.textBaseline = 'middle';
    ctx.fillStyle = COL.text; ctx.fillText(lines[0], bx + 7, by + 11);
    ctx.fillStyle = col; ctx.fillText(lines[1], bx + 7, by + 25);
  }
}

/** Sparkline of values (oldest first). */
export function drawSpark(cv, values, rgb, stroke) {
  const { ctx, w, h } = fitCanvas(cv);
  if (values.length < 2 || w < 10) return;
  let lo = Infinity, hi = -Infinity;
  for (const v of values) { if (v < lo) lo = v; if (v > hi) hi = v; }
  if (hi === lo) { hi += 1; lo = Math.max(0, lo - 1); }
  const pad = (hi - lo) * 0.12;
  lo = Math.max(0, lo - pad); hi += pad;
  const n = values.length;
  const xOf = (i) => (i / (n - 1)) * (w - 4) + 1;
  const yOf = (v) => 2 + (hi - v) / (hi - lo) * (h - 4);
  ctx.beginPath();
  ctx.moveTo(xOf(0), yOf(values[0]));
  for (let i = 1; i < n; i++) ctx.lineTo(xOf(i), yOf(values[i]));
  ctx.strokeStyle = stroke; ctx.lineWidth = 1.25; ctx.lineJoin = 'round';
  ctx.stroke();
  ctx.lineTo(xOf(n - 1), h); ctx.lineTo(xOf(0), h); ctx.closePath();
  const g = ctx.createLinearGradient(0, 0, 0, h);
  g.addColorStop(0, rgb + '0.28)'); g.addColorStop(1, rgb + '0)');
  ctx.fillStyle = g; ctx.fill();
  ctx.fillStyle = stroke;
  ctx.beginPath(); ctx.arc(xOf(n - 1), yOf(values[n - 1]), 2.2, 0, Math.PI * 2); ctx.fill();
}

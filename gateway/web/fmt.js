// Number / time formatting shared by panels and canvases.

const intFmt = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 });
const pad2 = (n) => (n < 10 ? '0' : '') + n;

/** ticks → display price. `fine` adds one digit (for half-tick mids). */
export function fmtPx(sym, ticks, fine = false) {
  if (ticks == null || !sym) return '—';
  const v = ticks * sym.tick;
  const dp = sym.dp + (fine && !Number.isInteger(ticks) ? 1 : 0);
  return v.toFixed(dp);
}

export function fmtInt(n) {
  return n == null ? '—' : intFmt.format(n);
}

/** lots; compact = 12.3k / 1.2M */
export function fmtQty(n, compact = false) {
  if (n == null) return '—';
  if (compact || n >= 1e6) {
    if (n >= 1e9) return (n / 1e9).toFixed(n >= 1e10 ? 1 : 2) + 'B';
    if (n >= 1e6) return (n / 1e6).toFixed(n >= 1e7 ? 1 : 2) + 'M';
    if (n >= 1e4) return (n / 1e3).toFixed(n >= 1e5 ? 0 : 1) + 'k';
  }
  return intFmt.format(n);
}

/** nanoseconds → "850 ns" / "12.4 µs" / "1.25 ms" */
export function fmtNs(ns) {
  if (ns == null || !isFinite(ns)) return '—';
  if (ns < 1000) return Math.round(ns) + ' ns';
  if (ns < 1e6) return (ns / 1e3).toFixed(ns < 1e4 ? 2 : ns < 1e5 ? 1 : 0) + ' µs';
  if (ns < 1e9) return (ns / 1e6).toFixed(ns < 1e7 ? 2 : 1) + ' ms';
  return (ns / 1e9).toFixed(2) + ' s';
}

export function fmtClock(ms, sec = true) {
  const d = new Date(ms);
  const s = pad2(d.getHours()) + ':' + pad2(d.getMinutes());
  return sec ? s + ':' + pad2(d.getSeconds()) : s;
}

export function fmtPct(x) {
  if (x == null || !isFinite(x)) return '—';
  const v = x * 100;
  return (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(2) + '%';
}

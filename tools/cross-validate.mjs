// Cross-validator for the GPT-based snapshot layout: compare two latest/ dirs (each has <exchange>.json with exchanges.<ex>.instruments).
// Usage: node tools/cross-validate.mjs --a <dirA> --b <dirB> [--price-bps 100] [--out reports/cross-validate.json]
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const args = {};
for (let i = 2; i < process.argv.length; i += 1) {
  if (process.argv[i].startsWith('--')) args[process.argv[i].slice(2)] = process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : true;
}
if (!args.a || !args.b) { console.error('usage: node tools/cross-validate.mjs --a <latestDirA> --b <latestDirB> [--price-bps 100] [--out file]'); process.exit(2); }
const readJson = (p, fb = null) => { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (_) { return fb; } };

function loadDir(dir) {
  const out = {};
  if (!fs.existsSync(dir)) return out;
  for (const f of fs.readdirSync(dir)) {
    if (!f.endsWith('.json') || f === 'index.json') continue;
    const snap = readJson(path.join(dir, f), null);
    if (!snap?.exchanges) continue;
    for (const [ex, v] of Object.entries(snap.exchanges)) out[ex] = v.instruments || {};
  }
  return out;
}
const pct = (arr, p) => { if (!arr.length) return null; const s = [...arr].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]; };

const A = loadDir(args.a);
const B = loadDir(args.b);
const threshold = Number(args['price-bps'] || 100);
const report = { schema: 'quant.crossvalidate.v1', generated_at: Date.now(), generated_at_iso: new Date().toISOString(), dir_a: args.a, dir_b: args.b, price_bps_threshold: threshold, exchanges: {} };
let totalCommon = 0, totalFlagged = 0;

for (const ex of Object.keys(A).filter((k) => B[k])) {
  const ia = A[ex], ib = B[ex];
  const ids = Object.keys(ia);
  const common = ids.filter((k) => ib[k]);
  const onlyA = ids.length - common.length;
  const onlyB = Object.keys(ib).filter((k) => !ia[k]).length;
  const bps = [], lag = [], flagged = [];
  for (const id of common) {
    const ta = ia[id]?.ticker, tb = ib[id]?.ticker;
    const pa = ta?.data?.last_price, pb = tb?.data?.last_price;
    if (pa && pb) {
      const mid = (pa + pb) / 2;
      const d = mid > 0 ? (Math.abs(pa - pb) / mid) * 10000 : 0;
      bps.push(d);
      if (d > threshold) flagged.push({ id, last_a: pa, last_b: pb, bps: Number(d.toFixed(2)) });
    }
    if (ta?.recv_ts && tb?.recv_ts) lag.push(ta.recv_ts - tb.recv_ts);
  }
  const absLag = lag.map((v) => Math.abs(v));
  report.exchanges[ex] = {
    common: common.length, only_a: onlyA, only_b: onlyB,
    match_rate_pct: ids.length ? Number(((common.length / ids.length) * 100).toFixed(2)) : 0,
    price_diff_bps: { p50: pct(bps, 50), p95: pct(bps, 95), max: bps.length ? Math.max(...bps) : null },
    recv_lag_ms_signed: { p50: pct(lag, 50), p95: pct(lag, 95) },
    recv_lag_ms_abs: { p50: pct(absLag, 50), p95: pct(absLag, 95), max: absLag.length ? Math.max(...absLag) : null },
    flagged_over_threshold: flagged.length, flagged_sample: flagged.slice(0, 10),
  };
  totalCommon += common.length;
  totalFlagged += flagged.length;
}
report.totals = { exchanges_compared: Object.keys(report.exchanges).length, common_instruments: totalCommon, flagged: totalFlagged };
const out = args.out || path.join(ROOT, 'reports', 'cross-validate.json');
fs.mkdirSync(path.dirname(out), { recursive: true });
fs.writeFileSync(out, JSON.stringify(report, null, 2));
console.log(`cross-validate: exchanges=${report.totals.exchanges_compared} common=${totalCommon} flagged=${totalFlagged} -> ${out}`);
for (const [ex, r] of Object.entries(report.exchanges)) console.log(`  ${ex.padEnd(8)} common=${r.common} onlyA=${r.only_a} onlyB=${r.only_b} bps_p95=${r.price_diff_bps.p95} lag_abs_p95=${r.recv_lag_ms_abs.p95}ms flagged=${r.flagged_over_threshold}`);
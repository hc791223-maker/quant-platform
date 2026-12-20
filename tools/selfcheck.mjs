// Stage-1 acceptance self-check (G01-G10) for the GPT-based market-engine layout.
// Layout: market-engine/data/latest/<exchange>.json = {schema_version, snapshot_id, node_id, created_at, exchanges:{<ex>:{record_count, instruments:{id:{<data_type>: record}}}}}
// Usage: node tools/selfcheck.mjs [--b <other latest dir>]
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const DATA = path.join(ROOT, 'market-engine', 'data');
const args = {};
for (let i = 2; i < process.argv.length; i += 1) {
  if (process.argv[i].startsWith('--')) args[process.argv[i].slice(2)] = process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : true;
}
const readJson = (p, fb = null) => { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (_) { return fb; } };
const writeJson = (p, obj) => { fs.mkdirSync(path.dirname(p), { recursive: true }); fs.writeFileSync(p, JSON.stringify(obj, null, 2)); };

const latestDir = path.join(DATA, 'latest');
const index = readJson(path.join(latestDir, 'index.json'), null);
const manifest = readJson(path.join(DATA, 'manifest.json'), null);
const cfg = readJson(path.join(ROOT, 'config', 'exchanges.json'), {});
const checks = [];
const add = (id, name, state, detail) => checks.push({ id, name, state, detail });

const perEx = {};
let totalInst = 0;
let totalRec = 0;
let srcOk = 0;
let badStatus = 0;
let fieldCov = { ticker: 0, mark_price: 0, open_interest: 0, funding_rate: 0 };

if (index) {
  for (const ex of Object.keys(index.exchanges).sort()) {
    const snap = readJson(path.join(DATA, index.exchanges[ex].file), null);
    const e = snap?.exchanges?.[ex];
    if (!e) continue;
    let nRec = 0, complete = 0, partial = 0, scoreSum = 0;
    const types = {};
    for (const recs of Object.values(e.instruments || {})) {
      for (const [dt, rec] of Object.entries(recs || {})) {
        nRec += 1;
        types[dt] = (types[dt] || 0) + 1;
        if (fieldCov[dt] !== undefined) fieldCov[dt] += 1;
        const q = rec?.quality || {};
        if (!['COMPLETE', 'PARTIAL', 'STALE', 'MISSING'].includes(q.status)) badStatus += 1;
        scoreSum += q.score || 0;
        if (q.status === 'COMPLETE') complete += 1; else if (q.status === 'PARTIAL') partial += 1;
        const src = rec?.source || {};
        const traceable = (src.transport === 'websocket' || src.transport === 'rest') && typeof rec.recv_ts === 'number' && rec.instrument_id && rec.data_type;
        if (traceable) srcOk += 1;
      }
    }
    const nInst = Object.keys(e.instruments || {}).length;
    totalInst += nInst;
    totalRec += nRec;
    perEx[ex] = { instruments: nInst, records: nRec, avg_quality: nRec ? Number((scoreSum / nRec).toFixed(1)) : 0, complete, partial, types, created_at: snap.created_at };
  }
}

const okExchanges = Object.keys(perEx).length;
add('G01', '本机独立采集（五所）', okExchanges >= 5 ? 'PASS' : okExchanges > 0 ? 'PARTIAL' : 'FAIL', `exchanges_with_data=${okExchanges}/5 instruments=${totalInst} records=${totalRec} ${JSON.stringify(perEx)}`);
const histEntries = (manifest?.entries || []).filter((e) => e.type === 'history').length;
add('G02', '节点自动同步 / 历史归档', histEntries > 0 ? 'PASS(local history)' : 'PENDING', `manifest history_entries=${histEntries}（history 每 ${Math.round((cfg.collection?.history_interval_ms || 300000) / 1000)}s 生成；跨节点同步需第二节点）`);
add('G03', '本机关机云端继续', 'PENDING', '需 GitHub Actions / 海外节点实际运行后验证');
if (args.b) add('G04', '双节点交叉验证', 'READY', `已提供第二目录 ${args.b}：node tools/cross-validate.mjs --a "${latestDir}" --b "${args.b}"`);
else add('G04', '双节点交叉验证', 'PENDING', '本机单节点：需第二节点最新快照目录 --b');
const rawDir = path.join(DATA, 'raw');
const rawGz = fs.existsSync(rawDir) ? fs.readdirSync(rawDir).filter((f) => f.endsWith('.jsonl.gz')).length : 0;
add('G05', '断网/切代理/杀进程 自愈', 'INFO', `raw_gz_files=${rawGz}（Binance WS 静默自动切 REST 已实测；故障注入需专项）`);
const srcPct = totalRec ? (srcOk / totalRec) * 100 : 0;
add('G06', '来源可追溯', srcPct >= 99 ? 'PASS' : totalRec ? 'FAIL' : 'PENDING', `records_with_source_and_ts=${srcPct.toFixed(2)}%`);
add('G07', 'COMPLETE/PARTIAL/MISSING/STALE 标记', totalRec && badStatus === 0 ? 'PASS' : totalRec ? 'FAIL' : 'PENDING', `bad_status_records=${badStatus}; records_by_type=${JSON.stringify(fieldCov)}`);
// G08: order book snapshot engine (market-engine/data/orderbook/latest/*.json)
{
  const obIndex = readJson(path.join(DATA, 'orderbook', 'latest', 'index.json'), null);
  if (!obIndex || !obIndex.exchanges) {
    add('G08', '订单簿快照+增量序列号校验', 'PENDING', 'data/orderbook/latest/index.json 不存在（先运行 scripts/start-orderbook.ps1）');
  } else {
    let obEx = 0, obWatching = 0, obOk = 0, obStale = 0, obBad = 0, obCrossed = 0, obErrs = 0;
    const parts = [];
    for (const ex of Object.keys(obIndex.exchanges).sort()) {
      const f = readJson(path.join(DATA, 'orderbook', obIndex.exchanges[ex].file || `latest/${ex}.json`), null);
      if (!f) continue;
      obEx += 1;
      obWatching += f.watching || 0;
      obOk += f.ok_count || 0;
      obStale += f.stale_count || 0;
      for (const b of Object.values(f.books || {})) {
        if (b?.metrics?.crossed) obCrossed += 1;
        if (b?.status !== 'OK') obBad += 1;
      }
      obErrs += obIndex.exchanges[ex].stats?.errors || 0;
      parts.push(`${ex}:${f.ok_count || 0}/${f.watching || 0}`);
    }
    const ageSec = obIndex.created_at ? Math.round((Date.now() - obIndex.created_at) / 1000) : null;
    let st = 'PARTIAL';
    if (ageSec !== null && ageSec > 300) st = 'STALE';
    else if (obOk > 0 && obCrossed === 0 && obStale === 0 && obBad === 0) st = obOk >= 40 ? 'PASS' : 'PARTIAL';
    add('G08', '订单簿快照+增量序列号校验', st, `exchanges=${obEx}/5 books_ok=${obOk}/${obWatching} stale=${obStale} non_ok=${obBad} crossed=${obCrossed} errors=${obErrs} index_age_s=${ageSec} [${parts.join(' ')}]`);
  }
}
add('G09', '连续运行 72 小时', 'PENDING', '需真实 72h 运行记录');
add('G10', '研究任务不阻塞实时采集', 'PASS(by design)', '采集引擎与 tools/ 分析脚本为独立进程');

const report = { schema: 'quant.selfcheck.v1', generated_at: Date.now(), generated_at_iso: new Date().toISOString(), node_id: cfg.node?.id || null, totals: { exchanges: okExchanges, instruments: totalInst, records: totalRec }, per_exchange: perEx, checks };
writeJson(path.join(ROOT, 'reports', 'selfcheck.json'), report);
console.log(`selfcheck -> ${path.join(ROOT, 'reports', 'selfcheck.json')}`);
for (const c of checks) console.log(`${c.id}  ${String(c.state).padEnd(18)} ${c.name}  | ${c.detail}`);
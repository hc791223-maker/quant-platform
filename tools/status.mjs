// Print collector status: runtime pid + data/latest/index.json + manifest summary.
// Usage: node tools/status.mjs   (or ..\scripts\status.ps1)
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const DATA = path.join(ROOT, 'market-engine', 'data');
const readJson = (p, fb = null) => { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (_) { return fb; } };

const cfg = readJson(path.join(ROOT, 'config', 'exchanges.json'), {});
const pid = Number((() => { try { return fs.readFileSync(path.join(ROOT, 'runtime', 'engine.pid'), 'utf8').trim(); } catch (_) { return ''; } })());
let alive = false;
if (pid) { try { process.kill(pid, 0); alive = true; } catch (_) { alive = false; } }

const idx = readJson(path.join(DATA, 'latest', 'index.json'), null);
const manifest = readJson(path.join(DATA, 'manifest.json'), null);
const now = Date.now();
console.log(`node_id=${cfg.node?.id || '?'} pid=${pid || '-'} engine=${alive ? 'ALIVE' : 'NOT_RUNNING'} config_proxy=${cfg.proxy || 'env/direct'}`);
if (idx) {
  console.log(`latest_snapshot=${new Date(idx.created_at).toISOString()} age=${Math.round((now - idx.created_at) / 1000)}s exchanges=${Object.keys(idx.exchanges).length}`);
  for (const [ex, v] of Object.entries(idx.exchanges).sort()) {
    const snap = readJson(path.join(DATA, v.file), null);
    const e = snap?.exchanges?.[ex];
    let q = '', types = {};
    if (e) {
      let sum = 0, n = 0, complete = 0;
      for (const recs of Object.values(e.instruments)) {
        for (const [dt, rec] of Object.entries(recs)) {
          types[dt] = (types[dt] || 0) + 1;
          const score = rec?.quality?.score ?? 0;
          sum += score; n += 1;
          if (rec?.quality?.status === 'COMPLETE') complete += 1;
        }
      }
      q = `avgQ=${n ? (sum / n).toFixed(1) : 0} complete=${complete}/${n} types=${JSON.stringify(types)}`;
    }
    console.log(`${ex.padEnd(8)} instruments=${String(v.instrument_count).padStart(4)} records=${String(v.record_count).padStart(5)} ${q}`);
  }
} else {
  console.log('latest/index.json not found (engine not started yet?)');
}
if (manifest) {
  const entries = manifest.entries || [];
  const hist = entries.filter((e) => e.type === 'history').length;
  console.log(`manifest entries=${entries.length} history=${hist} updated=${manifest.updated_at ? new Date(manifest.updated_at).toISOString() : '-'}`);
}
const rawDir = path.join(DATA, 'raw');
if (fs.existsSync(rawDir)) {
  const files = fs.readdirSync(rawDir).filter((f) => f.endsWith('.jsonl.gz'));
  const bytes = files.reduce((s, f) => s + fs.statSync(path.join(rawDir, f)).size, 0);
  console.log(`raw gz files=${files.length} total=${(bytes / 1048576).toFixed(2)} MB (last: ${files.sort().slice(-1)[0] || '-'})`);
}
import { readdir, readFile, stat } from 'node:fs/promises';
import path from 'node:path';
import { gunzipSync } from 'node:zlib';

const root = path.resolve('data');
const latestDir = path.join(root, 'latest');
const rawDir = path.join(root, 'raw');
const manifestPath = path.join(root, 'manifest.json');
const index = JSON.parse(await readFile(path.join(latestDir, 'index.json'), 'utf8'));
const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));

if (!index || typeof index.exchanges !== 'object') throw new Error('latest/index.json invalid');
for (const [exchange, meta] of Object.entries(index.exchanges)) {
  const file = path.join(root, meta.file);
  const snapshot = JSON.parse(await readFile(file, 'utf8'));
  if (!snapshot.exchanges?.[exchange]) throw new Error(`snapshot missing exchange ${exchange}`);
}

const latestEntries = manifest.entries.filter(x => x.type === 'latest');
const historyEntries = manifest.entries.filter(x => x.type === 'history');
const latestPaths = latestEntries.map(x => x.file);
if (new Set(latestPaths).size !== latestPaths.length) throw new Error('duplicate latest manifest entries');
if (historyEntries.length > 500) throw new Error(`history manifest exceeds 500 entries: ${historyEntries.length}`);

const rawFiles = (await readdir(rawDir)).filter(x => /^market-\d{4}-\d{2}-\d{2}-\d{2}\.jsonl\.gz$/.test(x));
if (rawFiles.length === 0) throw new Error('no daily compressed JSONL file found');
let rawLines = 0;
let compressedBytes = 0;
for (const name of rawFiles) {
  const file = path.join(rawDir, name);
  const compressed = await readFile(file);
  compressedBytes += (await stat(file)).size;
  const text = gunzipSync(compressed).toString('utf8');
  for (const line of text.split('\n')) {
    if (!line) continue;
    JSON.parse(line);
    rawLines++;
  }
}
if (rawLines === 0) throw new Error('compressed JSONL contains no records');

console.log('A-3 SMOKE PASS');
console.log(`exchange snapshots: ${Object.keys(index.exchanges).join(', ')}`);
console.log(`raw files: ${rawFiles.length}; valid JSONL records: ${rawLines}; compressed bytes: ${compressedBytes}`);
console.log(`manifest latest: ${latestEntries.length}; history: ${historyEntries.length}`);

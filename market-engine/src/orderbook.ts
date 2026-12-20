// G08 order book entry: watches top-N USDT perpetual contracts per exchange, rebuilds L1/L2 top-N books,
// computes spread / depth / imbalance metrics, writes data/orderbook/latest/<exchange>.json (+index) every
// snapshot_interval_ms and gz history every history_interval_ms. Graceful stop via runtime/stop-ob.request.
import { readFile, mkdir, writeFile, rename, rm } from "node:fs/promises";
import { existsSync, readFileSync } from "node:fs";
import { gzipSync } from "node:zlib";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createNetworkClients } from "./network/proxy.js";
import { calcMetrics, roundLevels, type RawBook } from "./orderbook/book.js";
import {
  startOkxOrderBook, startBybitOrderBook, startBitgetOrderBook, startGateOrderBook, startBinanceOrderBook,
  type CollectorStats
} from "./orderbook/collectors.js";

interface ObConfig {
  enabled: boolean;
  node_id?: string;
  top_n: number;
  levels: number;
  snapshot_interval_ms: number;
  history_interval_ms: number;
  rest_poll_ms?: number;
  exchanges: Record<string, boolean>;
  fallback_symbols?: Record<string, string[]>;
}

interface AppConfig { node: { id: string }; proxy?: string | null; collection?: { stale_threshold_ms?: number } }

const here = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(here, "..");
const platformRoot = path.resolve(projectRoot, "..");
const configPath = path.join(platformRoot, "config", "orderbook.json");
const mainConfig = JSON.parse(await readFile(path.join(platformRoot, "config", "exchanges.json"), "utf8")) as AppConfig;
const cfg = JSON.parse(await readFile(configPath, "utf8")) as ObConfig;
if (!cfg.enabled) { console.log("[OB] disabled in config/orderbook.json"); process.exit(0); }

const nodeId = cfg.node_id ?? mainConfig.node?.id ?? "node-local-001";
const dataDir = path.join(projectRoot, "data", "orderbook");
const latestDir = path.join(dataDir, "latest");
const historyDir = path.join(dataDir, "history");
const EXCHANGES = ["binance", "okx", "bybit", "bitget", "gate"] as const;

const DEFAULT_FALLBACK: Record<string, string[]> = {
  binance: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  okx: ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP", "XRP-USDT-SWAP", "DOGE-USDT-SWAP"],
  bybit: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  bitget: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  gate: ["BTC_USDT", "ETH_USDT", "SOL_USDT", "XRP_USDT", "DOGE_USDT"]
};

interface WatchItem { symbol: string; instrumentId: string; }

async function buildWatchlist(exchange: string): Promise<WatchItem[]> {
  const fallback = (cfg.fallback_symbols?.[exchange] ?? DEFAULT_FALLBACK[exchange] ?? []).slice(0, cfg.top_n);
  try {
    const snap = JSON.parse(await readFile(path.join(projectRoot, "data", "latest", `${exchange}.json`), "utf8")) as Record<string, any>;
    const instruments = snap?.exchanges?.[exchange]?.instruments as Record<string, Record<string, any>> | undefined;
    if (!instruments) throw new Error("no instruments");
    const rows: Array<{ symbol: string; id: string; turnover: number }> = [];
    for (const [id, recs] of Object.entries(instruments)) {
      const t = recs?.ticker;
      if (!t?.native_symbol) continue;
      const rawTurnover = Number(t?.data?.turnover_24h ?? 0);
      const lastPrice = Number(t?.data?.last_price ?? 0);
      if (!(rawTurnover > 0)) continue;
      // OKX turnover_24h is denominated in base currency; other exchanges report quote (USDT) volume.
      const notional = exchange === "okx" ? rawTurnover * lastPrice : rawTurnover;
      rows.push({ symbol: String(t.native_symbol), id, turnover: Number.isFinite(notional) ? notional : 0 });
    }
    rows.sort((a, b) => b.turnover - a.turnover);
    const picked = rows.slice(0, cfg.top_n).map(r => ({ symbol: r.symbol, instrumentId: r.id }));
    if (picked.length >= Math.min(3, cfg.top_n)) return picked;
  } catch { /* fall through */ }
  return fallback.map(s => ({ symbol: s, instrumentId: `${exchange.toUpperCase()}:USDT-PERP:${s}` }));
}

const watchlists = new Map<string, WatchItem[]>();
for (const ex of EXCHANGES) {
  if (cfg.exchanges?.[ex] === false) continue;
  watchlists.set(ex, await buildWatchlist(ex));
}
for (const [ex, w] of watchlists) console.log(`[OB] ${ex}: watching ${w.length} symbols: ${w.map(x => x.symbol).join(",")}`);

const books = new Map<string, Map<string, RawBook>>();
const stats = new Map<string, CollectorStats>();
for (const ex of watchlists.keys()) { books.set(ex, new Map()); stats.set(ex, { messages: 0, errors: 0, reconnects: 0, last_error: null }); }

// Contract size → base-coin units (OKX ctVal×ctMult, Gate quanto_multiplier); Binance/Bybit/Bitget linear sizes are already in base coin.
const sizeMultiplier = new Map<string, Map<string, number>>();

function onBook(b: RawBook): void {
  const m = books.get(b.exchange);
  if (!m || !watchlists.get(b.exchange)!.some(w => w.symbol === b.nativeSymbol)) return;
  const k = sizeMultiplier.get(b.exchange)?.get(b.nativeSymbol) ?? 1;
  const scale = (lv: Array<[number, number]>): Array<[number, number]> => (k !== 1 ? lv.map(([p, s]) => [p, s * k] as [number, number]) : lv);
  m.set(b.nativeSymbol, { ...b, bids: roundLevels(scale(b.bids).slice(0, 50)), asks: roundLevels(scale(b.asks).slice(0, 50)) });
}

const net = createNetworkClients({ proxy: mainConfig.proxy ?? undefined });

async function loadMultipliers(): Promise<void> {
  if (watchlists.has("okx")) {
    const m = new Map<string, number>();
    try {
      const r = await net.fetchJson<Record<string, any>>("https://www.okx.com/api/v5/public/instruments?instType=SWAP");
      for (const it of (r?.data ?? [])) {
        const v = Number(it.ctVal) * Number(it.ctMult ?? 1);
        if (it.instId && v > 0) m.set(String(it.instId), v);
      }
      console.log(`[OB] OKX multipliers loaded: ${m.size}`);
    } catch (e) { console.error("[OB] OKX ctVal fetch failed, using 1:", String(e).slice(0, 140)); }
    sizeMultiplier.set("okx", m);
  }
  if (watchlists.has("gate")) {
    const g = new Map<string, number>();
    try {
      const r = await net.fetchJson<unknown>("https://api.gateio.ws/api/v4/futures/usdt/contracts");
      for (const it of (Array.isArray(r) ? r : []) as Array<Record<string, any>>) {
        const v = Number(it.quanto_multiplier);
        if (it.name && v > 0) g.set(String(it.name), v);
      }
      console.log(`[OB] Gate multipliers loaded: ${g.size}`);
    } catch (e) { console.error("[OB] Gate quanto_multiplier fetch failed, using 1:", String(e).slice(0, 140)); }
    sizeMultiplier.set("gate", g);
  }
}
await loadMultipliers();
const stopFns: Array<() => Promise<void>> = [];
const restPollMs = cfg.rest_poll_ms ?? 1000;
for (const ex of watchlists.keys()) {
  const symbols = watchlists.get(ex)!.map(w => w.symbol);
  const st = stats.get(ex)!;
  try {
    if (ex === "okx") stopFns.push(startOkxOrderBook(symbols, nodeId, net, onBook, st));
    else if (ex === "bybit") stopFns.push(startBybitOrderBook(symbols, nodeId, net, onBook, st));
    else if (ex === "bitget") stopFns.push(startBitgetOrderBook(symbols, nodeId, net, onBook, st));
    else if (ex === "gate") stopFns.push(startGateOrderBook(symbols, nodeId, net, onBook, st, restPollMs));
    else if (ex === "binance") stopFns.push(startBinanceOrderBook(symbols, nodeId, net, onBook, st, restPollMs));
  } catch (e) { console.error(`[OB] ${ex} start failed:`, e); }
}

async function atomicWrite(target: string, data: Buffer | string): Promise<void> {
  const tmp = `${target}.tmp`;
  await writeFile(tmp, data);
  try { await rename(tmp, target); } catch { await rm(target, { force: true }); await rename(tmp, target); }
}

const staleThreshold = mainConfig.collection?.stale_threshold_ms ?? 15000;

function buildExchangePayload(exchange: string, now: number): Record<string, any> {
  const wl = watchlists.get(exchange) ?? [];
  const m = books.get(exchange) ?? new Map<string, RawBook>();
  const out: Record<string, any> = {};
  let okCount = 0; let staleCount = 0;
  for (const item of wl) {
    const b = m.get(item.symbol);
    if (!b) continue;
    const levels = Math.max(1, cfg.levels);
    const bids = b.bids.slice(0, levels);
    const asks = b.asks.slice(0, levels);
    const metrics = calcMetrics(bids, asks);
    const age = now - b.recvTs;
    const status = age > staleThreshold ? "STALE" : (bids.length && asks.length ? "OK" : "PARTIAL");
    if (status === "OK") okCount++; else if (status === "STALE") staleCount++;
    out[item.instrumentId] = {
      schema_version: "1.0.0",
      exchange, instrument_id: item.instrumentId, native_symbol: item.symbol,
      status, updated_at: b.recvTs, age_ms: Math.max(0, age), exchange_ts: b.exchangeTs, transport: b.transport,
      seq: b.seq, prev_seq: b.prevSeq, levels_requested: levels, size_unit: "base",
      bids, asks, metrics
    };
  }
  return {
    schema_version: "1.0.0", exchange, node_id: nodeId, created_at: now,
    watching: wl.length, book_count: Object.keys(out).length, ok_count: okCount, stale_count: staleCount,
    books: out
  };
}

async function writeLatest(): Promise<void> {
  const now = Date.now();
  await mkdir(latestDir, { recursive: true });
  const index: Record<string, any> = { schema_version: "1.0.0", node_id: nodeId, created_at: now, exchanges: {} };
  for (const ex of watchlists.keys()) {
    const payload = buildExchangePayload(ex, now);
    await atomicWrite(path.join(latestDir, `${ex}.json`), JSON.stringify(payload));
    const st = stats.get(ex)!;
    index.exchanges[ex] = {
      file: `latest/${ex}.json`, book_count: payload.book_count, ok_count: payload.ok_count, stale_count: payload.stale_count,
      watching: payload.watching, stats: { messages: st.messages, errors: st.errors, last_error: st.last_error }
    };
  }
  await atomicWrite(path.join(latestDir, "index.json"), JSON.stringify(index, null, 2));
}

async function writeHistory(): Promise<void> {
  const now = Date.now();
  const d = new Date(now);
  const dir = path.join(historyDir, String(d.getUTCFullYear()), String(d.getUTCMonth() + 1).padStart(2, "0"), String(d.getUTCDate()).padStart(2, "0"));
  await mkdir(dir, { recursive: true });
  for (const ex of watchlists.keys()) {
    const payload = buildExchangePayload(ex, now);
    await writeFile(path.join(dir, `ob-${nodeId}-${ex}-${now}.json.gz`), gzipSync(Buffer.from(JSON.stringify(payload), "utf8"), { level: 1 }));
  }
  // retention cleanup (keep 7 days)
  try {
    const cutoff = now - 7 * 86400000;
    const walk = async (p: string): Promise<void> => {
      const entries = await (await import("node:fs/promises")).readdir(p, { withFileTypes: true }).catch(() => []);
      for (const e of entries) {
        const full = path.join(p, e.name);
        if (e.isDirectory()) await walk(full);
        else if (e.name.endsWith(".json.gz")) {
          const st = await (await import("node:fs/promises")).stat(full).catch(() => null);
          if (st && st.mtimeMs < cutoff) await rm(full, { force: true });
        }
      }
    };
    await walk(historyDir);
  } catch { /* ignore */ }
}

let stopping = false;
let snapshotTimer: NodeJS.Timeout | null = null;
let historyTimer: NodeJS.Timeout | null = null;
const stopRequestFile = path.join(platformRoot, "runtime", "stop-ob.request");
const stopWatcher = setInterval(() => {
  if (existsSync(stopRequestFile)) { try { readFileSync(stopRequestFile); } catch { /* ignore */ } void shutdown("STOP_REQUEST").finally(() => process.exit(0)); }
}, 500);

async function shutdown(signal: string): Promise<void> {
  if (stopping) return;
  stopping = true;
  console.log(`[OB][SHUTDOWN] ${signal}; stopping orderbook collectors...`);
  clearInterval(stopWatcher);
  if (snapshotTimer) clearInterval(snapshotTimer);
  if (historyTimer) clearInterval(historyTimer);
  await Promise.allSettled(stopFns.map(fn => fn()));
  await writeLatest().catch(e => console.error("[OB] final snapshot:", e));
  await net.close().catch(() => undefined);
  try { await rm(stopRequestFile, { force: true }); } catch { /* ignore */ }
  console.log("[OB][SHUTDOWN] complete");
}
process.once("SIGINT", () => void shutdown("SIGINT").finally(() => process.exit(0)));
process.once("SIGTERM", () => void shutdown("SIGTERM").finally(() => process.exit(0)));

await mkdir(latestDir, { recursive: true });
console.log(`[OB][BOOT] node=${nodeId}; proxy=${net.proxyUrl ? "enabled" : "direct"}; snapshot_interval=${cfg.snapshot_interval_ms}ms`);
snapshotTimer = setInterval(() => void writeLatest().catch(e => console.error("[OB] snapshot failed:", e)), Math.max(500, cfg.snapshot_interval_ms));
historyTimer = setInterval(() => void writeHistory().catch(e => console.error("[OB] history failed:", e)), Math.max(30000, cfg.history_interval_ms));
await new Promise(resolve => setTimeout(resolve, 6000)); // let first pushes arrive
await writeLatest();
console.log("[OB][BOOT] orderbook engine started");
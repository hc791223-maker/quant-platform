// G08 order book entry (GPT review 2026-12-21 applied: OB-05 contract specs, OB-06 depth layers, credibility levels).
// Watches top-N USDT linear perpetual contracts per exchange, rebuilds books, computes native metrics + unified L1/L5/L10/L20
// notional depth layers, writes data/orderbook/latest/<exchange>.json (+index) every snapshot_interval_ms and gz history
// every history_interval_ms. Graceful stop via runtime/stop-ob.request.
import { readFile, mkdir, writeFile, rename, rm, appendFile } from "node:fs/promises";
import { existsSync, readFileSync } from "node:fs";
import { gzipSync } from "node:zlib";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createNetworkClients } from "./network/proxy.js";
import { calcMetrics, calcDepthLayers, roundLevels, validateBook, type ContractSpec, type RawBook } from "./orderbook/book.js";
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
const NATIVE_LEVELS: Record<string, number> = { binance: 20, okx: 5, bybit: 50, bitget: 15, gate: 20 };
const SCHEMA_VERSION = "1.1.0";

const DEFAULT_FALLBACK: Record<string, string[]> = {
  binance: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  okx: ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP", "XRP-USDT-SWAP", "DOGE-USDT-SWAP"],
  bybit: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  bitget: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  gate: ["BTC_USDT", "ETH_USDT", "SOL_USDT", "XRP_USDT", "DOGE_USDT"]
};

const net = createNetworkClients({ proxy: mainConfig.proxy ?? undefined });

// ---------------- OB-05: contract specification layer (only USDT linear perpetuals are admitted) ----------------
const specs = new Map<string, Map<string, ContractSpec>>();
for (const ex of EXCHANGES) specs.set(ex, new Map<string, ContractSpec>());

function linearSymbolSpec(exchange: string, symbol: string): ContractSpec | undefined {
  // Binance / Bybit / Bitget linear perpetual sizes are already denominated in base coin (multiplier 1).
  if (!/^[A-Z0-9]+USDT$/.test(symbol)) return undefined;
  const baseAsset = symbol.slice(0, -4);
  if (!baseAsset) return undefined;
  return {
    exchange, nativeSymbol: symbol, baseAsset, quoteAsset: "USDT", settleAsset: "USDT",
    contractType: "linear_perpetual", sizeUnit: "base", baseMultiplier: 1, linear: true
  };
}

function specFor(exchange: string, symbol: string): ContractSpec | undefined {
  if (exchange === "binance" || exchange === "bybit" || exchange === "bitget") return linearSymbolSpec(exchange, symbol);
  return specs.get(exchange)?.get(symbol);
}

// Contract-spec fetches are startup-critical: retry transient proxy/network failures with a hard timeout.
async function fetchJsonRetry<T>(url: string, attempts = 4, timeoutMs = 20000): Promise<T> {
  let lastErr: unknown;
  for (let i = 0; i < attempts; i += 1) {
    try {
      return await net.fetchJson<T>(url, { signal: AbortSignal.timeout(timeoutMs) });
    } catch (e) {
      lastErr = e;
      if (i < attempts - 1) await new Promise<void>(resolve => setTimeout(resolve, 1200 * (i + 1)));
    }
  }
  throw lastErr;
}

async function loadContractSpecs(): Promise<void> {
  if (cfg.exchanges?.okx !== false) {
    const map = specs.get("okx")!;
    let total = 0;
    try {
      const r = await fetchJsonRetry<Record<string, any>>("https://www.okx.com/api/v5/public/instruments?instType=SWAP");
      const rows = Array.isArray(r?.data) ? r.data : [];
      total = rows.length;
      for (const it of rows) {
        const instId = String(it.instId ?? "");
        const baseAsset = instId.split("-")[0];
        const ctVal = Number(it.ctVal);
        const ctMult = Number(it.ctMult ?? 1);
        const ok = it.instType === "SWAP" && it.settleCcy === "USDT" && String(it.ctValCcy ?? "") === baseAsset && ctVal > 0 && ctMult > 0;
        if (!ok || !baseAsset) continue;
        map.set(instId, {
          exchange: "okx", nativeSymbol: instId, baseAsset, quoteAsset: "USDT", settleAsset: "USDT",
          contractType: "linear_perpetual", sizeUnit: "contracts", baseMultiplier: ctVal * ctMult, linear: true
        });
      }
      console.log(`[OB] OKX contract specs: ${map.size} valid / ${total} total (SWAP, settleCcy=USDT, ctValCcy=base)`);
    } catch (e) {
      console.error("[OB] OKX contract spec fetch failed (okx order book disabled this run):", String(e).slice(0, 140));
    }
  }
  if (cfg.exchanges?.gate !== false) {
    const map = specs.get("gate")!;
    let total = 0; let statusUnknown = 0;
    try {
      const r = await fetchJsonRetry<unknown>("https://api.gateio.ws/api/v4/futures/usdt/contracts");
      const rows = (Array.isArray(r) ? r : []) as Array<Record<string, any>>;
      total = rows.length;
      for (const it of rows) {
        const name = String(it.name ?? "");
        const baseAsset = name.split("_")[0];
        const qm = Number(it.quanto_multiplier);
        // Gate /futures/usdt/contracts 只返回 USDT 结算永续（无 settle 字段，结算币由端点决定）；要求 direct 线性、乘数>0。
        // P0-6: status 缺失不得默认放行，记 SPEC_STATUS_UNKNOWN 并排除；只接受 status === "trading"。
        const status = String(it.status ?? "");
        if (!status) { statusUnknown += 1; continue; }
        const ok = String(it.type ?? "") === "direct" && qm > 0 && status === "trading";
        if (!ok || !baseAsset) continue;
        map.set(name, {
          exchange: "gate", nativeSymbol: name, baseAsset, quoteAsset: "USDT", settleAsset: "USDT",
          contractType: "linear_perpetual", sizeUnit: "contracts", baseMultiplier: qm, linear: true
        });
      }
      console.log(`[OB] Gate contract specs: ${map.size} valid / ${total} total (endpoint=usdt, type=direct, status=trading, quanto_multiplier>0); SPEC_STATUS_UNKNOWN=${statusUnknown} excluded`);
    } catch (e) {
      console.error("[OB] Gate contract spec fetch failed (gate order book disabled this run):", String(e).slice(0, 140));
    }
  }
}
await loadContractSpecs();

// ---------------- watchlist: Top-N by 24h USDT turnover, only contracts that have a valid linear spec ----------------
interface WatchItem { symbol: string; instrumentId: string; baseMultiplier: number; nativeCapacity: number; }

async function buildWatchlist(exchange: string): Promise<WatchItem[]> {
  const cap = NATIVE_LEVELS[exchange] ?? 20;
  const toItem = (symbol: string, id: string): WatchItem | null => {
    const sp = specFor(exchange, symbol);
    if (!sp) return null;
    return { symbol, instrumentId: id, baseMultiplier: sp.baseMultiplier, nativeCapacity: cap };
  };
  const fallback = (cfg.fallback_symbols?.[exchange] ?? DEFAULT_FALLBACK[exchange] ?? []).slice(0, cfg.top_n);
  try {
    const snap = JSON.parse(await readFile(path.join(projectRoot, "data", "latest", `${exchange}.json`), "utf8")) as Record<string, any>;
    const instruments = snap?.exchanges?.[exchange]?.instruments as Record<string, Record<string, any>> | undefined;
    if (!instruments) throw new Error("no instruments");
    const rows: Array<{ symbol: string; id: string; turnover: number }> = [];
    for (const [id, recs] of Object.entries(instruments)) {
      const t = recs?.ticker;
      if (!t?.native_symbol) continue;
      const symbol = String(t.native_symbol);
      if (!specFor(exchange, symbol)) continue; // OB-05: ineligible contracts never enter G08
      const rawTurnover = Number(t?.data?.turnover_24h ?? 0);
      const lastPrice = Number(t?.data?.last_price ?? 0);
      if (!(rawTurnover > 0)) continue;
      // OKX turnover_24h is denominated in base currency; other exchanges report quote (USDT) volume.
      const notional = exchange === "okx" ? rawTurnover * lastPrice : rawTurnover;
      rows.push({ symbol, id, turnover: Number.isFinite(notional) ? notional : 0 });
    }
    rows.sort((a, b) => b.turnover - a.turnover);
    const picked: WatchItem[] = [];
    for (const r of rows) { if (picked.length >= cfg.top_n) break; const it = toItem(r.symbol, r.id); if (it) picked.push(it); }
    if (picked.length >= Math.min(3, cfg.top_n)) return picked;
  } catch { /* fall through to fallback */ }
  const fb: WatchItem[] = [];
  for (const s of fallback) { const it = toItem(s, `${exchange.toUpperCase()}:USDT-PERP:${s}`); if (it) fb.push(it); }
  return fb;
}

const watchlists = new Map<string, WatchItem[]>();
for (const ex of EXCHANGES) {
  if (cfg.exchanges?.[ex] === false) continue;
  const wl = await buildWatchlist(ex);
  if (wl.length === 0) { console.error(`[OB] ${ex}: no eligible USDT-linear instruments (check spec fetch); exchange skipped`); continue; }
  watchlists.set(ex, wl);
}
for (const [ex, w] of watchlists) console.log(`[OB] ${ex}: watching ${w.length} symbols: ${w.map(x => x.symbol).join(",")}`);

const books = new Map<string, Map<string, RawBook>>();
const stats = new Map<string, CollectorStats>();
for (const ex of watchlists.keys()) { books.set(ex, new Map()); stats.set(ex, { messages: 0, errors: 0, reconnects: 0, last_error: null }); }

function onBook(b: RawBook): void {
  const m = books.get(b.exchange);
  const wl = watchlists.get(b.exchange);
  if (!m || !wl) return;
  const item = wl.find(w => w.symbol === b.nativeSymbol);
  if (!item) return;
  const k = item.baseMultiplier;
  const scale = (lv: Array<[number, number]>): Array<[number, number]> => (k !== 1 ? lv.map(([p, s]) => [p, s * k] as [number, number]) : lv);
  m.set(b.nativeSymbol, { ...b, bids: roundLevels(scale(b.bids).slice(0, 50)), asks: roundLevels(scale(b.asks).slice(0, 50)) });
}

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

let atomicSeq = 0;
async function atomicWrite(target: string, data: Buffer | string): Promise<void> {
  const tmp = `${target}.${process.pid}.${++atomicSeq}.tmp`;
  await writeFile(tmp, data);
  try { await rename(tmp, target); } catch { await rm(target, { force: true }); await rename(tmp, target); }
}

const staleThreshold = mainConfig.collection?.stale_threshold_ms ?? 15000;

function buildExchangePayload(exchange: string, now: number): Record<string, any> {
  const wl = watchlists.get(exchange) ?? [];
  const m = books.get(exchange) ?? new Map<string, RawBook>();
  const nativeCap = NATIVE_LEVELS[exchange] ?? 20;
  const wantLevels = Math.max(1, Math.min(cfg.levels, nativeCap));
  const out: Record<string, any> = {};
  let okCount = 0; let staleCount = 0; let invalidCount = 0;
  for (const item of wl) {
    const b = m.get(item.symbol);
    if (!b) continue;
    const bids = b.bids.slice(0, wantLevels);
    const asks = b.asks.slice(0, wantLevels);
    const metrics = calcMetrics(bids, asks);
    const resyncing = b.resyncState === "RESYNCING";
    const check = resyncing ? { valid: false, reasons: ["RESYNCING"] } : validateBook(bids, asks);
    const age = now - b.recvTs;
    const stale = age > staleThreshold;
    // RESYNCING is never downgraded to STALE: it is explicitly INVALID until a fresh snapshot arrives.
    const status = resyncing ? "INVALID" : (stale ? "STALE" : (check.valid ? "OK" : "INVALID"));
    if (status === "OK") okCount++; else if (status === "STALE") staleCount++; else invalidCount++;
    const cred = status === "OK"
      ? { level: "L2", status: "VALID" }
      : (status === "STALE" ? { level: "L1", status: "DEGRADED" } : { level: "L0", status: "INVALID" });
    out[item.instrumentId] = {
      schema_version: SCHEMA_VERSION,
      exchange, instrument_id: item.instrumentId, native_symbol: item.symbol,
      status, valid: status === "OK", invalid_reasons: check.reasons, resync_state: b.resyncState ?? null,
      updated_at: b.recvTs, age_ms: Math.max(0, age),
      exchange_ts: b.exchangeTs, exchange_ts_basis: b.exchangeTsBasis,
      transport: b.transport, seq: b.seq, prev_seq: b.prevSeq,
      levels_requested: wantLevels, native_levels_capacity: nativeCap, size_unit: "base", base_multiplier: item.baseMultiplier,
      bids, asks, metrics,
      depth_layers: calcDepthLayers(bids, asks),
      depth_coverage: {
        bid_levels: bids.length, ask_levels: asks.length,
        l5: `${Math.min(bids.length, asks.length, 5)}/5`, l10: `${Math.min(bids.length, asks.length, 10)}/10`, l20: `${Math.min(bids.length, asks.length, 20)}/20`
      },
      credibility: cred
    };
  }
  const bookCount = Object.keys(out).length;
  const missingCount = Math.max(0, wl.length - bookCount);
  const exCred = okCount > 0 && okCount === wl.length && missingCount === 0 && staleCount === 0 && invalidCount === 0
    ? { level: "L2", status: "VALID" }
    : (okCount > 0 ? { level: "L1", status: "DEGRADED" } : { level: "L0", status: "INVALID" });
  return {
    schema_version: SCHEMA_VERSION, exchange, node_id: nodeId, created_at: now,
    native_levels_capacity: nativeCap, levels_requested: wantLevels,
    watching: wl.length, book_count: bookCount, ok_count: okCount, stale_count: staleCount,
    invalid_count: invalidCount, missing_count: missingCount, credibility: exCred,
    books: out
  };
}

// G09 audit counters: every history write attempt is accounted for (no silent skipping).
const historyStats = { write_success: 0, write_errors: 0, skipped: 0, last_success_at: null as number | null };

async function writeLatest(): Promise<void> {
  const now = Date.now();
  await mkdir(latestDir, { recursive: true });
  const index: Record<string, any> = { schema_version: SCHEMA_VERSION, node_id: nodeId, created_at: now, exchanges: {} };
  for (const ex of watchlists.keys()) {
    const payload = buildExchangePayload(ex, now);
    await atomicWrite(path.join(latestDir, `${ex}.json`), JSON.stringify(payload));
    const st = stats.get(ex)!;
    index.exchanges[ex] = {
      file: `latest/${ex}.json`, book_count: payload.book_count, ok_count: payload.ok_count, stale_count: payload.stale_count,
      invalid_count: payload.invalid_count, missing_count: payload.missing_count, watching: payload.watching,
      native_levels_capacity: payload.native_levels_capacity, levels_requested: payload.levels_requested,
      credibility: payload.credibility,
      stats: {
        messages: st.messages, errors: st.errors, reconnects: st.reconnects, resyncs: st.resyncs ?? 0,
        seq_regressions: st.seq_regressions ?? 0,
        ws_snapshots: st.ws_snapshots ?? 0, book_reinitializations: st.book_reinitializations ?? 0,
        resync_attempts: st.resync_attempts ?? 0, resync_successes: st.resync_successes ?? 0, resync_failures: st.resync_failures ?? 0,
        reconnect_recovery_ms: st.reconnect_recovery_ms ?? null, reconnect_recovery_max_ms: st.reconnect_recovery_max_ms ?? null,
        reconnect_recovery_failures: st.reconnect_recovery_failures ?? 0, delta_buffer_overflow: st.delta_buffer_overflow ?? 0,
        last_error: st.last_error, per_symbol: st.per_symbol ?? null
      }
    };
  }
  index.history = historyStats;
  await atomicWrite(path.join(latestDir, "index.json"), JSON.stringify(index, null, 2));
}

// 串行化 latest 写入：定时快照与启动/停止时的写入不得并发（并发 rename 同一目标会 ENOENT 崩进程）。
let latestChain: Promise<void> = Promise.resolve();
function scheduleLatest(): Promise<void> {
  latestChain = latestChain.catch(() => undefined).then(() => writeLatest());
  return latestChain;
}
let historyBusy = false;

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
let statusTimer: NodeJS.Timeout | null = null;
const statusLogFile = path.join(platformRoot, "logs", "orderbook-status.jsonl");

function statusSample(): Record<string, any> {
  const now = Date.now();
  const exchanges: Record<string, any> = {};
  for (const ex of watchlists.keys()) {
    const p = buildExchangePayload(ex, now);
    const st = stats.get(ex)!;
    let restAvg = null; let restMax = null; let restUpdates = 0; let restErrors = 0;
    if (st.per_symbol) {
      const vals = Object.values(st.per_symbol);
      restUpdates = vals.reduce((a, v) => a + v.updates, 0);
      restErrors = vals.reduce((a, v) => a + v.errors, 0);
      const avgs = vals.map(v => v.avg_interval_ms).filter((x): x is number => typeof x === "number");
      const maxs = vals.map(v => v.max_interval_ms).filter((x): x is number => typeof x === "number");
      restAvg = avgs.length ? Math.round(avgs.reduce((a, b) => a + b, 0) / avgs.length) : null;
      restMax = maxs.length ? Math.max(...maxs) : null;
    }
    exchanges[ex] = {
      watching: p.watching, valid_books: p.ok_count, stale_books: p.stale_count, invalid_books: p.invalid_count, missing_books: p.missing_count,
      reconnects: st.reconnects, ws_snapshots: st.ws_snapshots ?? 0, book_reinitializations: st.book_reinitializations ?? 0,
      resync_attempts: st.resync_attempts ?? 0, resync_successes: st.resync_successes ?? 0, resync_failures: st.resync_failures ?? 0,
      sequence_errors: st.seq_regressions ?? 0, reconnect_recovery_ms: st.reconnect_recovery_ms ?? null, reconnect_recovery_failures: st.reconnect_recovery_failures ?? 0,
      delta_buffer_overflow: st.delta_buffer_overflow ?? 0, errors: st.errors,
      rest_updates: restUpdates, rest_errors: restErrors, rest_avg_interval_ms: restAvg, rest_max_interval_ms: restMax
    };
  }
  return { timestamp: now, iso: new Date(now).toISOString(), process_started_at: now - Math.round(process.uptime() * 1000), process_uptime_s: Math.round(process.uptime()), rss_memory: process.memoryUsage().rss, exchanges };
}
async function appendStatusLine(): Promise<void> {
  try { await appendFile(statusLogFile, JSON.stringify(statusSample()) + "\n"); } catch (e) { console.error("[OB] status log failed:", String(e).slice(0, 140)); }
}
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
  if (statusTimer) clearInterval(statusTimer);
  await Promise.allSettled(stopFns.map(fn => fn()));
  await scheduleLatest().catch(e => console.error("[OB] final snapshot:", e));
  await net.close().catch(() => undefined);
  try { await rm(stopRequestFile, { force: true }); } catch { /* ignore */ }
  console.log("[OB][SHUTDOWN] complete");
}
process.once("SIGINT", () => void shutdown("SIGINT").finally(() => process.exit(0)));
process.once("SIGTERM", () => void shutdown("SIGTERM").finally(() => process.exit(0)));

await mkdir(latestDir, { recursive: true });
console.log(`[OB][BOOT] node=${nodeId}; proxy=${net.proxyUrl ? "enabled" : "direct"}; snapshot_interval=${cfg.snapshot_interval_ms}ms`);
snapshotTimer = setInterval(() => void scheduleLatest().catch(e => console.error("[OB] snapshot failed:", e)), Math.max(500, cfg.snapshot_interval_ms));
historyTimer = setInterval(() => {
  if (historyBusy) { historyStats.skipped += 1; return; }
  historyBusy = true;
  void writeHistory()
    .then(() => { historyStats.write_success += 1; historyStats.last_success_at = Date.now(); })
    .catch(e => { historyStats.write_errors += 1; console.error("[OB] history failed:", e); })
    .finally(() => { historyBusy = false; });
}, Math.max(30000, cfg.history_interval_ms));
statusTimer = setInterval(() => void appendStatusLine(), 30000);
await new Promise<void>(resolve => setTimeout(resolve, 6000)); // let first pushes arrive
await scheduleLatest().catch(e => console.error("[OB] initial snapshot failed:", e));
void appendStatusLine();
console.log("[OB][BOOT] orderbook engine started");
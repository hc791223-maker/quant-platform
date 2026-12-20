// G08 order book collectors (GPT review 2026-12-21 applied: OB-01/02/03/04 + sequence guards).
// OKX books5 (WS full snapshot), Bybit orderbook.50 (WS snapshot + delta with u continuity + buffered REST resync),
// Bitget books15 (WS full snapshot), Gate & Binance REST snapshot polling (per-symbol independent loops, no overlap,
// monotonic update-id checks, per-symbol cadence stats).
import type { NetworkClients } from "../network/proxy.js";
import { startResilientWs } from "../adapters/resilient-ws.js";
import type { AdapterOptions } from "../adapters/types.js";
import { applyDelta, levelsFromMap, toDeltaLevels, toLevels, type RawBook } from "./book.js";

export type BookHandler = (book: RawBook) => void;
export interface SymbolStat { updates: number; errors: number; avg_interval_ms: number | null; max_interval_ms: number | null; }
export interface CollectorStats {
  messages: number;
  errors: number;
  reconnects: number;
  resyncs?: number;
  seq_regressions?: number;
  last_error: string | null;
  per_symbol?: Record<string, SymbolStat>;
}

const num = (v: unknown): number => { const n = Number(v); return Number.isFinite(n) ? n : 0; };

function adapterOptions(nodeId: string, symbols: string[], net: NetworkClients): AdapterOptions {
  return { nodeId, symbols, maxSymbolsPerSubscription: 10, wsAgent: net.wsAgent, fetchJson: net.fetchJson };
}

function bumpSeqRegression(stats: CollectorStats, msg: string): void {
  stats.errors += 1;
  stats.seq_regressions = (stats.seq_regressions ?? 0) + 1;
  stats.last_error = msg.slice(0, 200);
}

// ---------------- OKX: books5 (full 5-level snapshot each push, seqId monotonic guard) ----------------
export function startOkxOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats): () => Promise<void> {
  const lastSeqId = new Map<string, number>();
  const stop = startResilientWs({
    name: "OB-OKX",
    url: "wss://ws.okx.com:8443/ws/v5/public",
    options: adapterOptions(nodeId, symbols, net),
    subscribe: ws => {
      const args = symbols.map(instId => ({ channel: "books5", instId }));
      for (let i = 0; i < args.length; i += 30) ws.send(JSON.stringify({ op: "subscribe", args: args.slice(i, i + 30) }));
    },
    heartbeat: ws => ws.send("ping"),
    heartbeatMs: 20000,
    onMessage: raw => {
      stats.messages++;
      const text = raw.toString();
      if (text === "pong" || text === "ping") return; // OKX app-level heartbeat reply
      try {
        const msg = JSON.parse(text) as Record<string, any>;
        const channel = String(msg?.arg?.channel ?? msg?.event ?? "");
        if (channel === "error") { stats.errors++; stats.last_error = JSON.stringify(msg).slice(0, 200); return; }
        if (msg?.arg?.channel !== "books5" || !Array.isArray(msg.data)) return;
        for (const d of msg.data) {
          const instId = String(msg.arg.instId ?? d.instId ?? "");
          if (!instId) continue;
          const seq = d.seqId !== undefined ? num(d.seqId) : null;
          if (seq !== null) {
            const prev = lastSeqId.get(instId);
            if (prev !== undefined && seq < prev) { bumpSeqRegression(stats, `okx seqId regressed ${instId} ${seq}<${prev}`); continue; }
            lastSeqId.set(instId, seq);
          }
          onBook({
            exchange: "okx", nativeSymbol: instId,
            bids: toLevels(d.bids, true), asks: toLevels(d.asks, false),
            exchangeTs: num(d.ts) || null, exchangeTsBasis: "event", recvTs: Date.now(), transport: "websocket",
            seq, prevSeq: d.prevSeqId !== undefined ? num(d.prevSeqId) : null
          });
        }
      } catch (e) { stats.errors++; stats.last_error = String(e).slice(0, 200); }
    }
  });
  return stop;
}

// ---------------- Bybit: orderbook.50.<symbol> snapshot + delta; u continuity; delta buffer during REST resync ----------------
export function startBybitOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats): () => Promise<void> {
  const bids = new Map<string, Map<number, number>>();
  const asks = new Map<string, Map<number, number>>();
  const lastSeq = new Map<string, number>();
  const lastU = new Map<string, bigint>(); // per-symbol update id; delta must be prevU + 1, u=1 means re-initialisation
  const resyncing = new Set<string>();
  const resyncScheduled = new Set<string>();
  const buffer = new Map<string, Array<{ u: bigint | null; b: Array<[number, number]>; a: Array<[number, number]>; seq: number; ts: number | null }>>();
  const retryTimers = new Set<NodeJS.Timeout>();
  let stopped = false;

  const emit = (s: string, ts: number | null, seq: number, prevSeq: number | null): void => {
    const bm = bids.get(s); const am = asks.get(s);
    if (!bm || !am) return;
    onBook({
      exchange: "bybit", nativeSymbol: s,
      bids: levelsFromMap(bm, true, 50), asks: levelsFromMap(am, false, 50),
      exchangeTs: ts, exchangeTsBasis: ts ? "event" : null, recvTs: Date.now(), transport: "websocket",
      seq: seq || null, prevSeq
    });
  };

  const scheduleResync = (s: string): void => {
    if (stopped || resyncScheduled.has(s) || resyncing.has(s)) return;
    resyncScheduled.add(s);
    const t = setTimeout(() => { retryTimers.delete(t); resyncScheduled.delete(s); void resync(s); }, 1000);
    retryTimers.add(t);
  };

  const resync = async (s: string): Promise<void> => {
    if (stopped || resyncing.has(s)) return;
    resyncing.add(s);
    buffer.set(s, []);
    try {
      const r = await net.fetchJson<Record<string, any>>(
        `https://api.bybit.com/v5/market/orderbook?category=linear&symbol=${encodeURIComponent(s)}&limit=50`
      );
      const res = r?.result;
      if (!res || !/^\d+$/.test(String(res.u ?? ""))) throw new Error(`bad snapshot ${String(r?.retMsg ?? "")}`);
      const bidMap = new Map<number, number>();
      const askMap = new Map<number, number>();
      applyDelta(bidMap, toDeltaLevels(res.b));
      applyDelta(askMap, toDeltaLevels(res.a));
      let curU = BigInt(String(res.u));
      const snapSeq = num(res.seq);
      let curSeq = snapSeq;
      // OB-02: replay deltas buffered while the REST snapshot was in flight.
      const buf = (buffer.get(s) ?? []).slice().sort((x, y) => (x.u === null ? 1 : y.u === null ? -1 : x.u < y.u ? -1 : x.u > y.u ? 1 : 0));
      let applied = 0;
      let gap = false;
      for (const d of buf) {
        if (d.u === null) continue;
        if (d.u <= curU) continue; // already reflected in snapshot
        if (d.u === curU + 1n) {
          applyDelta(bidMap, d.b); applyDelta(askMap, d.a);
          curU = d.u;
          if (d.seq) curSeq = d.seq;
          applied += 1;
        } else { gap = true; break; }
      }
      bids.set(s, bidMap); asks.set(s, askMap);
      lastU.set(s, curU); lastSeq.set(s, curSeq);
      stats.resyncs = (stats.resyncs ?? 0) + 1;
      stats.last_error = `resynced ${s} at u=${curU}${applied ? ` (+${applied} buffered deltas)` : ""}${gap ? " gap-in-buffer" : ""}`.slice(0, 200);
      buffer.set(s, []);
      resyncing.delete(s);
      emit(s, num(res.ts ?? 0) || null, curSeq, null); // publish rebuilt book immediately (prevSeq unknown against REST snapshot)
      if (gap) scheduleResync(s); // window missed while snapshot in flight -> one more round
    } catch (e) {
      stats.errors += 1; stats.last_error = `resync ${s}: ${String(e).slice(0, 140)}`;
      buffer.set(s, []);
      resyncing.delete(s);
      bids.delete(s); asks.delete(s); lastU.delete(s);
      scheduleResync(s);
    }
  };

  const stop = startResilientWs({
    name: "OB-BYBIT",
    url: "wss://stream.bybit.com/v5/public/linear",
    options: adapterOptions(nodeId, symbols, net),
    subscribe: ws => {
      const args = symbols.map(s => `orderbook.50.${s}`);
      for (let i = 0; i < args.length; i += 10) ws.send(JSON.stringify({ op: "subscribe", args: args.slice(i, i + 10) }));
    },
    heartbeat: ws => ws.send(JSON.stringify({ op: "ping" })),
    heartbeatMs: 20000,
    onMessage: raw => {
      stats.messages++;
      try {
        const msg = JSON.parse(raw.toString()) as Record<string, any>;
        if (msg?.op === "subscribe") return;
        const topic = String(msg?.topic ?? "");
        if (!topic.startsWith("orderbook.50.")) return;
        const d = msg?.data;
        if (!d) return;
        const s = String(d.s ?? topic.slice("orderbook.50.".length));
        const type = String(msg.type ?? "");
        const seq = num(d.seq);
        const uRaw = String(d.u ?? "");
        const u = /^\d+$/.test(uRaw) ? BigInt(uRaw) : null;
        let prevForMsg: number | null = null;
        if (type === "snapshot") {
          const bidMap = new Map<number, number>();
          const askMap = new Map<number, number>();
          applyDelta(bidMap, toDeltaLevels(d.b));
          applyDelta(askMap, toDeltaLevels(d.a));
          bids.set(s, bidMap); asks.set(s, askMap);
          lastSeq.set(s, seq);
          if (u !== null) lastU.set(s, u);
          buffer.set(s, []);
        } else if (type === "delta") {
          // OB-02: while a REST resync is in flight, buffer incoming deltas instead of dropping them.
          if (resyncing.has(s)) {
            const buf = buffer.get(s);
            if (buf && buf.length < 2000) buf.push({ u, b: toDeltaLevels(d.b), a: toDeltaLevels(d.a), seq, ts: num(d.ts ?? msg.ts) || null });
            return;
          }
          const bidMap = bids.get(s); const askMap = asks.get(s);
          const prevU = lastU.get(s);
          if (!bidMap || !askMap || prevU === undefined || u === null) { void resync(s); return; }
          // OB-01: Bybit resets u to 1 after service restart / precision change -> treat as re-initialisation.
          if (u === 1n) { void resync(s); return; }
          if (u <= prevU) { stats.errors++; stats.last_error = `stale u ${s} ${u}<=${prevU}`.slice(0, 200); return; }
          if (u > prevU + 1n) { void resync(s); return; } // gap: rebuild from REST snapshot (+ buffered deltas)
          prevForMsg = lastSeq.get(s) ?? null;
          applyDelta(bidMap, toDeltaLevels(d.b));
          applyDelta(askMap, toDeltaLevels(d.a));
          lastSeq.set(s, seq);
          lastU.set(s, u);
        } else return;
        emit(s, num(d.ts ?? msg.ts) || null, seq, prevForMsg);
      } catch (e) { stats.errors++; stats.last_error = String(e).slice(0, 200); }
    }
  });
  return async () => {
    stopped = true;
    for (const t of retryTimers) clearTimeout(t);
    retryTimers.clear();
    await stop();
  };
}

// ---------------- Bitget: books15 (full snapshot push) + seq monotonic guard (OB-08) ----------------
export function startBitgetOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats): () => Promise<void> {
  const lastSeq = new Map<string, bigint>();
  const stop = startResilientWs({
    name: "OB-BITGET",
    url: "wss://ws.bitget.com/v2/ws/public",
    options: adapterOptions(nodeId, symbols, net),
    subscribe: ws => {
      const args = symbols.map(instId => ({ instType: "USDT-FUTURES", channel: "books15", instId }));
      for (let i = 0; i < args.length; i += 10) ws.send(JSON.stringify({ op: "subscribe", args: args.slice(i, i + 10) }));
    },
    heartbeat: ws => ws.send("ping"),
    heartbeatMs: 20000,
    onMessage: raw => {
      stats.messages++;
      const text = raw.toString();
      if (text === "pong" || text === "ping") return; // Bitget app-level heartbeat reply
      try {
        const msg = JSON.parse(text) as Record<string, any>;
        if (msg?.event === "error") { stats.errors++; stats.last_error = JSON.stringify(msg).slice(0, 200); return; }
        if (msg?.arg?.channel !== "books15" || !Array.isArray(msg.data)) return;
        for (const d of msg.data) {
          const instId = String(d.instId ?? msg.arg.instId ?? "");
          if (!instId) continue;
          const seqRaw = String(d.seq ?? "");
          let seq: number | null = d.seq !== undefined ? num(d.seq) : null;
          if (/^\d+$/.test(seqRaw)) {
            const seqB = BigInt(seqRaw);
            const prev = lastSeq.get(instId);
            if (prev !== undefined && seqB < prev) { bumpSeqRegression(stats, `bitget seq regressed ${instId} ${seqB}<${prev}`); continue; }
            lastSeq.set(instId, seqB);
            if (seqB > BigInt(Number.MAX_SAFE_INTEGER)) seq = null; // avoid precision loss in JSON number
          }
          onBook({
            exchange: "bitget", nativeSymbol: instId,
            bids: toLevels(d.bids, true), asks: toLevels(d.asks, false),
            exchangeTs: num(d.ts) || null, exchangeTsBasis: "event", recvTs: Date.now(), transport: "websocket",
            seq, prevSeq: null
          });
        }
      } catch (e) { stats.errors++; stats.last_error = String(e).slice(0, 200); }
    }
  });
  return stop;
}

// ---------------- REST snapshot pollers: per-symbol independent loops, no overlap, monotonic update-id ----------------
function startRestPoller(
  exchange: "gate" | "binance",
  symbols: string[],
  nodeId: string,
  net: NetworkClients,
  onBook: BookHandler,
  stats: CollectorStats,
  intervalMs: number
): () => Promise<void> {
  let stopped = false;
  const sleep = (ms: number): Promise<void> => new Promise(r => setTimeout(r, ms));
  const per: Record<string, SymbolStat> = {};
  stats.per_symbol = per;
  const lastIds = new Map<string, number>();
  for (const s of symbols) per[s] = { updates: 0, errors: 0, avg_interval_ms: null, max_interval_ms: null };

  const pollOne = async (symbol: string): Promise<void> => {
    if (exchange === "gate") {
      const r = await net.fetchJson<Record<string, any>>(
        `https://api.gateio.ws/api/v4/futures/usdt/order_book?contract=${encodeURIComponent(symbol)}&limit=20&with_id=true`,
        { signal: AbortSignal.timeout(8000) }
      );
      const id = num(r.id);
      const prevId = lastIds.get(symbol);
      if (prevId !== undefined && id > 0 && id < prevId) throw new Error(`gate id regressed ${id}<${prevId}`);
      if (id > 0) lastIds.set(symbol, id);
      // OB-04: Gate 'current' = response generation time, 'update' = last order-book change time. exchange_ts uses update;
      // staleness uses recv_ts (age_ms) — an unchanged book is not a stale book.
      const upd = num(r.update);
      const exTs = upd > 0 ? (upd > 1e12 ? upd : upd * 1000) : null;
      stats.messages++;
      onBook({
        exchange: "gate", nativeSymbol: symbol,
        bids: toLevels(r.bids, true), asks: toLevels(r.asks, false),
        exchangeTs: exTs, exchangeTsBasis: exTs ? "last_change" : null, recvTs: Date.now(), transport: "rest",
        seq: id || null, prevSeq: prevId ?? null
      });
      return;
    }
    const r = await net.fetchJson<Record<string, any>>(
      `https://fapi.binance.com/fapi/v1/depth?symbol=${encodeURIComponent(symbol)}&limit=20`,
      { signal: AbortSignal.timeout(8000) }
    );
    const id = num(r.lastUpdateId);
    const prevId = lastIds.get(symbol);
    if (prevId !== undefined && id > 0 && id < prevId) throw new Error(`binance lastUpdateId regressed ${id}<${prevId}`);
    if (id > 0) lastIds.set(symbol, id);
    const t = num(r.T) || num(r.E) || 0; // T = transaction time, E = message output time; missing -> null (never fabricated)
    stats.messages++;
    onBook({
      exchange: "binance", nativeSymbol: symbol,
      bids: toLevels(r.bids, true), asks: toLevels(r.asks, false),
      exchangeTs: t > 0 ? t : null, exchangeTsBasis: t > 0 ? "event" : null, recvTs: Date.now(), transport: "rest",
      seq: id || null, prevSeq: prevId ?? null
    });
  };

  // OB-03: one independent async loop per symbol (sequential await inside a loop => no overlapping requests per symbol;
  // cadence measured per symbol instead of trusting the configured interval).
  const runSymbol = async (symbol: string, offsetMs: number): Promise<void> => {
    const ss = per[symbol];
    await sleep(offsetMs);
    let lastSuccessAt = 0;
    let errBackoff = 0;
    while (!stopped) {
      const t0 = Date.now();
      try {
        await pollOne(symbol);
        ss.updates += 1;
        if (lastSuccessAt > 0) {
          const gap = Math.max(0, t0 - lastSuccessAt);
          ss.avg_interval_ms = ss.avg_interval_ms === null ? gap : Math.round((ss.avg_interval_ms * (ss.updates - 2) + gap) / (ss.updates - 1));
          ss.max_interval_ms = ss.max_interval_ms === null ? gap : Math.max(ss.max_interval_ms, gap);
        }
        lastSuccessAt = t0;
        errBackoff = 0;
      } catch (e) {
        ss.errors += 1; stats.errors += 1; stats.last_error = `${symbol}: ${String(e).slice(0, 150)}`;
        errBackoff = Math.min(10000, errBackoff === 0 ? 500 : errBackoff * 2);
      }
      const elapsed = Date.now() - t0;
      const target = errBackoff > 0 ? errBackoff : intervalMs;
      await sleep(Math.max(50, target - elapsed));
    }
  };
  void nodeId;
  void Promise.all(symbols.map((s, i) => runSymbol(s, Math.floor((i * intervalMs) / Math.max(1, symbols.length)))));
  return async () => { stopped = true; };
}

export function startGateOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats, intervalMs = 1000): () => Promise<void> {
  return startRestPoller("gate", symbols, nodeId, net, onBook, stats, intervalMs);
}
export function startBinanceOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats, intervalMs = 1000): () => Promise<void> {
  return startRestPoller("binance", symbols, nodeId, net, onBook, stats, intervalMs);
}
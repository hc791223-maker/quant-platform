// G08 order book collectors: OKX books5 (WS snapshot), Bybit orderbook.50 (WS snapshot+delta, seq check),
// Bitget books15 (WS snapshot), Gate & Binance REST snapshot polling (per measured network constraints:
// Binance fstream WS delivers 0 messages here; Gate REST is fast and direct).
import type { NetworkClients } from "../network/proxy.js";
import { startResilientWs } from "../adapters/resilient-ws.js";
import type { AdapterOptions } from "../adapters/types.js";
import { applyDelta, levelsFromMap, toDeltaLevels, toLevels, type RawBook } from "./book.js";

export type BookHandler = (book: RawBook) => void;
export interface CollectorStats { messages: number; errors: number; reconnects: number; last_error: string | null; }

const num = (v: unknown): number => { const n = Number(v); return Number.isFinite(n) ? n : 0; };

function adapterOptions(nodeId: string, symbols: string[], net: NetworkClients): AdapterOptions {
  return { nodeId, symbols, maxSymbolsPerSubscription: 10, wsAgent: net.wsAgent, fetchJson: net.fetchJson };
}

// ---------------- OKX: books5 (full 5-level snapshot each push) ----------------
export function startOkxOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats): () => Promise<void> {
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
          onBook({
            exchange: "okx", nativeSymbol: instId,
            bids: toLevels(d.bids, true), asks: toLevels(d.asks, false),
            exchangeTs: num(d.ts) || null, recvTs: Date.now(), transport: "websocket",
            seq: d.seqId !== undefined ? num(d.seqId) : null, prevSeq: d.prevSeqId !== undefined ? num(d.prevSeqId) : null
          });
        }
      } catch (e) { stats.errors++; stats.last_error = String(e).slice(0, 200); }
    }
  });
  return stop;
}

// ---------------- Bybit: orderbook.50.<symbol> snapshot + delta with seq continuity ----------------
export function startBybitOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats): () => Promise<void> {
  const bids = new Map<string, Map<number, number>>();
  const asks = new Map<string, Map<number, number>>();
  const lastSeq = new Map<string, number>();
  const lastU = new Map<string, bigint>(); // per-symbol update id; delta must be prevU + 1, else resync
  const resyncing = new Set<string>();
  const resync = async (s: string): Promise<void> => {
    if (resyncing.has(s)) return;
    resyncing.add(s);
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
      bids.set(s, bidMap); asks.set(s, askMap);
      lastU.set(s, BigInt(String(res.u)));
      lastSeq.set(s, num(res.seq));
      stats.reconnects++;
      stats.last_error = `resynced ${s} at u=${String(res.u)}`;
    } catch (e) {
      stats.errors++; stats.last_error = `resync ${s}: ${String(e).slice(0, 120)}`;
      bids.delete(s); asks.delete(s); lastU.delete(s);
    } finally { resyncing.delete(s); }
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
        } else if (type === "delta") {
          const bidMap = bids.get(s); const askMap = asks.get(s);
          const prevU = lastU.get(s);
          if (!bidMap || !askMap || prevU === undefined || u === null) { void resync(s); return; }
          if (u <= prevU) { stats.errors++; stats.last_error = `stale u ${s} ${u}<=${prevU}`; return; }
          if (u > prevU + 1n) { void resync(s); return; } // gap: rebuild from REST snapshot
          prevForMsg = lastSeq.get(s) ?? null;
          applyDelta(bidMap, toDeltaLevels(d.b));
          applyDelta(askMap, toDeltaLevels(d.a));
          lastSeq.set(s, seq);
          lastU.set(s, u);
        } else return;
        const bidMap = bids.get(s); const askMap = asks.get(s);
        if (!bidMap || !askMap) return;
        onBook({
          exchange: "bybit", nativeSymbol: s,
          bids: levelsFromMap(bidMap, true, 50), asks: levelsFromMap(askMap, false, 50),
          exchangeTs: num(d.ts ?? msg.ts) || null, recvTs: Date.now(), transport: "websocket",
          seq: seq || null, prevSeq: prevForMsg
        });
      } catch (e) { stats.errors++; stats.last_error = String(e).slice(0, 200); }
    }
  });
  return stop;
}

// ---------------- Bitget: books15 (full snapshot push) ----------------
export function startBitgetOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats): () => Promise<void> {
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
          onBook({
            exchange: "bitget", nativeSymbol: instId,
            bids: toLevels(d.bids, true), asks: toLevels(d.asks, false),
            exchangeTs: num(d.ts) || null, recvTs: Date.now(), transport: "websocket",
            seq: d.seq !== undefined ? num(d.seq) : null, prevSeq: null
          });
        }
      } catch (e) { stats.errors++; stats.last_error = String(e).slice(0, 200); }
    }
  });
  return stop;
}

// ---------------- REST snapshot pollers (Gate, Binance) ----------------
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
  let timer: NodeJS.Timeout | null = null;
  const pollOne = async (symbol: string): Promise<void> => {
    try {
      if (exchange === "gate") {
        const r = await net.fetchJson<Record<string, any>>(
          `https://api.gateio.ws/api/v4/futures/usdt/order_book?contract=${encodeURIComponent(symbol)}&limit=20&with_id=true`
        );
        stats.messages++;
        onBook({
          exchange: "gate", nativeSymbol: symbol,
          bids: toLevels(r.bids, true), asks: toLevels(r.asks, false),
          exchangeTs: num(r.current ?? r.update) || null, recvTs: Date.now(), transport: "rest",
          seq: r.id !== undefined ? num(r.id) : null, prevSeq: null
        });
      } else {
        const r = await net.fetchJson<Record<string, any>>(
          `https://fapi.binance.com/fapi/v1/depth?symbol=${encodeURIComponent(symbol)}&limit=20`
        );
        stats.messages++;
        onBook({
          exchange: "binance", nativeSymbol: symbol,
          bids: toLevels(r.bids, true), asks: toLevels(r.asks, false),
          exchangeTs: num(r.E ?? r.T) || null, recvTs: Date.now(), transport: "rest",
          seq: r.lastUpdateId !== undefined ? num(r.lastUpdateId) : null, prevSeq: null
        });
      }
    } catch (e) { stats.errors++; stats.last_error = `${symbol}: ${String(e).slice(0, 160)}`; }
  };
  const run = async () => {
    if (stopped) return;
    for (const s of symbols) { if (stopped) return; await pollOne(s); }
  };
  void run();
  timer = setInterval(() => void run(), intervalMs);
  void nodeId;
  return async () => { stopped = true; if (timer) clearInterval(timer); };
}

export function startGateOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats, intervalMs = 1000): () => Promise<void> {
  return startRestPoller("gate", symbols, nodeId, net, onBook, stats, intervalMs);
}
export function startBinanceOrderBook(symbols: string[], nodeId: string, net: NetworkClients, onBook: BookHandler, stats: CollectorStats, intervalMs = 1000): () => Promise<void> {
  return startRestPoller("binance", symbols, nodeId, net, onBook, stats, intervalMs);
}
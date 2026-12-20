// G08 order book: shared types, contract spec, depth layers, metric calculation and book state helpers.
export type BookTransport = "websocket" | "rest";
export type ExchangeTsBasis = "event" | "server" | "last_change" | "local";

export interface RawBook {
  exchange: string;
  nativeSymbol: string;
  bids: Array<[number, number]>;
  asks: Array<[number, number]>;
  exchangeTs: number | null;
  exchangeTsBasis: ExchangeTsBasis | null;
  recvTs: number;
  transport: BookTransport;
  seq: number | null;
  prevSeq: number | null;
  /** Set by a collector when the local book was invalidated and is awaiting a fresh full snapshot (must not be published as VALID). */
  resyncState?: "RESYNCING" | null;
}

// Unified contract specification (GPT review 2026-12-21: G08 only admits USDT linear perpetuals).
export interface ContractSpec {
  exchange: string;
  nativeSymbol: string;
  baseAsset: string;
  quoteAsset: string;
  settleAsset: string;
  contractType: string;          // "linear_perpetual"
  sizeUnit: "base" | "contracts"; // native book size unit before normalization
  baseMultiplier: number;        // base-coin units per native size unit
  linear: boolean;
}

export interface DepthLayer {
  available: boolean;
  imbalance_notional: number | null;
  imbalance: number | null;
  bid_notional: number | null;
  ask_notional: number | null;
  levels_used: number;
  reason?: string;
}

export interface DepthLayers {
  l1: DepthLayer;
  l5: DepthLayer;
  l10: DepthLayer;
  l20: DepthLayer;
}

export interface BookMetrics {
  best_bid: number | null;
  best_ask: number | null;
  mid_price: number | null;
  spread: number | null;
  spread_bps: number | null;
  bid_levels: number;
  ask_levels: number;
  bid_depth_size: number;
  ask_depth_size: number;
  bid_depth_notional: number;
  ask_depth_notional: number;
  imbalance: number | null;
  imbalance_notional: number | null;
  crossed: boolean;
}

const num = (v: unknown): number => {
  const n = Number(v);
  return Number.isFinite(n) ? n : 0;
};
const r6 = (v: number): number => Number(v.toFixed(6));
const r4 = (v: number): number => Number(v.toFixed(4));

export function toLevels(input: unknown, descending: boolean): Array<[number, number]> {
  if (!Array.isArray(input)) return [];
  const out: Array<[number, number]> = [];
  for (const row of input) {
    let price = 0;
    let size = 0;
    if (Array.isArray(row)) {
      price = num(row[0]);
      size = num(row[1]);
    } else if (row && typeof row === "object") {
      const r = row as Record<string, unknown>;
      price = num(r.p ?? r.price ?? r[0]);
      size = num(r.s ?? r.size ?? r.q ?? r[1]);
    }
    if (price > 0 && size > 0) out.push([price, size]);
  }
  out.sort((a, b) => (descending ? b[0] - a[0] : a[0] - b[0]));
  return out;
}

// Delta/snapshot level parser that KEEPS size === 0 entries (size 0 means "delete this level" in Bybit deltas).
export function toDeltaLevels(input: unknown): Array<[number, number]> {
  if (!Array.isArray(input)) return [];
  const out: Array<[number, number]> = [];
  for (const row of input) {
    if (!Array.isArray(row)) continue;
    const price = num(row[0]);
    const size = num(row[1]);
    if (price > 0 && size >= 0) out.push([price, size]);
  }
  return out;
}

export function applyDelta(base: Map<number, number>, changes: Array<[number, number]>): void {
  for (const [price, size] of changes) {
    if (size <= 0) base.delete(price);
    else base.set(price, size);
  }
}

export function levelsFromMap(map: Map<number, number>, descending: boolean, limit: number): Array<[number, number]> {
  const arr = Array.from(map.entries()).sort((a, b) => (descending ? b[0] - a[0] : a[0] - b[0]));
  return arr.slice(0, limit);
}

export function calcMetrics(bids: Array<[number, number]>, asks: Array<[number, number]>): BookMetrics {
  const bestBid = bids.length ? bids[0][0] : null;
  const bestAsk = asks.length ? asks[0][0] : null;
  const mid = bestBid !== null && bestAsk !== null ? (bestBid + bestAsk) / 2 : null;
  const spread = bestBid !== null && bestAsk !== null ? bestAsk - bestBid : null;
  const spreadBps = spread !== null && mid !== null && mid > 0 ? (spread / mid) * 10000 : null;
  const bidDepth = bids.reduce((s, [, size]) => s + size, 0);
  const askDepth = asks.reduce((s, [, size]) => s + size, 0);
  const total = bidDepth + askDepth;
  const bidNotional = bids.reduce((s, [price, size]) => s + price * size, 0);
  const askNotional = asks.reduce((s, [price, size]) => s + price * size, 0);
  const totalNotional = bidNotional + askNotional;
  return {
    best_bid: bestBid,
    best_ask: bestAsk,
    mid_price: mid,
    spread,
    spread_bps: spreadBps === null ? null : Number(spreadBps.toFixed(4)),
    bid_levels: bids.length,
    ask_levels: asks.length,
    bid_depth_size: r6(bidDepth),
    ask_depth_size: r6(askDepth),
    bid_depth_notional: r4(bidNotional),
    ask_depth_notional: r4(askNotional),
    imbalance: total > 0 ? r6((bidDepth - askDepth) / total) : null,
    imbalance_notional: totalNotional > 0 ? r6((bidNotional - askNotional) / totalNotional) : null,
    crossed: bestBid !== null && bestAsk !== null ? bestBid >= bestAsk : false
  };
}

// Unified comparison layer (GPT review: do NOT compare raw imbalance across exchanges with different native depths;
// compute L1/L5/L10/L20 notional imbalance layers; missing depth must be reported as unavailable, never padded with zeros).
function depthLayer(bids: Array<[number, number]>, asks: Array<[number, number]>, n: number): DepthLayer {
  const b = bids.slice(0, n);
  const a = asks.slice(0, n);
  if (b.length < n || a.length < n) {
    return { available: false, imbalance_notional: null, imbalance: null, bid_notional: null, ask_notional: null, levels_used: Math.min(b.length, a.length), reason: "INSUFFICIENT_DEPTH" };
  }
  const sideOk = (lv: Array<[number, number]>, desc: boolean): boolean => lv.every(([p, sz], i) => Number.isFinite(p) && Number.isFinite(sz) && p > 0 && sz > 0 && (i === 0 || (desc ? p < lv[i - 1][0] : p > lv[i - 1][0])));
  if (!sideOk(b, true) || !sideOk(a, false)) {
    return { available: false, imbalance_notional: null, imbalance: null, bid_notional: null, ask_notional: null, levels_used: n, reason: "INVALID_ORDER" };
  }
  const bidN = b.reduce((s, [p, sz]) => s + p * sz, 0);
  const askN = a.reduce((s, [p, sz]) => s + p * sz, 0);
  const bidS = b.reduce((s, [, sz]) => s + sz, 0);
  const askS = a.reduce((s, [, sz]) => s + sz, 0);
  const totN = bidN + askN;
  const totS = bidS + askS;
  return {
    available: true,
    imbalance_notional: totN > 0 ? r6((bidN - askN) / totN) : null,
    imbalance: totS > 0 ? r6((bidS - askS) / totS) : null,
    bid_notional: r4(bidN),
    ask_notional: r4(askN),
    levels_used: n
  };
}

export function calcDepthLayers(bids: Array<[number, number]>, asks: Array<[number, number]>): DepthLayers {
  return { l1: depthLayer(bids, asks, 1), l5: depthLayer(bids, asks, 5), l10: depthLayer(bids, asks, 10), l20: depthLayer(bids, asks, 20) };
}

// Per-book validity used by selfcheck (GPT: price/size finite positive, bid desc / ask asc, not crossed).
export function validateBook(bids: Array<[number, number]>, asks: Array<[number, number]>): { valid: boolean; reasons: string[] } {
  const reasons: string[] = [];
  if (!bids.length || !asks.length) reasons.push("EMPTY_SIDE");
  const finitePositive = (lv: Array<[number, number]>): boolean => lv.every(([p, s]) => Number.isFinite(p) && Number.isFinite(s) && p > 0 && s > 0);
  if (!finitePositive(bids)) reasons.push("BAD_BID_VALUES");
  if (!finitePositive(asks)) reasons.push("BAD_ASK_VALUES");
  // strict ordering: duplicate price levels are abnormal (same price must be aggregated into one level).
  for (let i = 1; i < bids.length; i += 1) if (bids[i][0] >= bids[i - 1][0]) { reasons.push("BIDS_NOT_STRICTLY_DESC"); break; }
  for (let i = 1; i < asks.length; i += 1) if (asks[i][0] <= asks[i - 1][0]) { reasons.push("ASKS_NOT_STRICTLY_ASC"); break; }
  if (bids.length && asks.length && bids[0][0] >= asks[0][0]) reasons.push("CROSSED");
  return { valid: reasons.length === 0, reasons };
}

export function roundLevels(levels: Array<[number, number]>): Array<[number, number]> {
  return levels.map(([p, s]) => [p, Number(s.toFixed(8))]);
}
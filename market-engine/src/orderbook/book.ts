// G08 order book: shared types, metric calculation and book state helpers.
export type BookTransport = "websocket" | "rest";

export interface RawBook {
  exchange: string;
  nativeSymbol: string;
  bids: Array<[number, number]>;
  asks: Array<[number, number]>;
  exchangeTs: number | null;
  recvTs: number;
  transport: BookTransport;
  seq: number | null;
  prevSeq: number | null;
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
    bid_depth_size: Number(bidDepth.toFixed(6)),
    ask_depth_size: Number(askDepth.toFixed(6)),
    bid_depth_notional: Number(bidNotional.toFixed(4)),
    ask_depth_notional: Number(askNotional.toFixed(4)),
    imbalance: total > 0 ? Number(((bidDepth - askDepth) / total).toFixed(6)) : null,
    imbalance_notional: totalNotional > 0 ? Number(((bidNotional - askNotional) / totalNotional).toFixed(6)) : null,
    crossed: bestBid !== null && bestAsk !== null ? bestBid >= bestAsk : false
  };
}

export function roundLevels(levels: Array<[number, number]>): Array<[number, number]> {
  return levels.map(([p, s]) => [p, Number(s.toFixed(8))]);
}
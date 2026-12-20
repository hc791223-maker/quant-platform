import type { ExchangeName, Instrument } from "../core/instrument.js";
import { normalizeMarketData, type DataType, type NormalizedMarketData } from "../core/normalizer.js";
import type { AdapterOptions, MarketDataHandler } from "./types.js";

export function asObject(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}
export function asArray(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.map(asObject) : [];
}
export function numTs(value: unknown): number | null {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? n : null;
}
export function makeInstrument(exchange: ExchangeName, nativeSymbol: string, base: string): Instrument {
  const b = base.toUpperCase();
  return {
    exchange,
    instrumentId: `${exchange.toUpperCase()}:USDT-PERP:${b}-USDT`,
    nativeSymbol,
    baseAsset: b,
    quoteAsset: "USDT",
    settleAsset: "USDT",
    productType: "USDT-PERP"
  };
}

function numericField(value: unknown): number | null | undefined {
  if (value === undefined) return undefined;
  if (value === null || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

/** Convert untrusted exchange payload fields into the normalized numeric schema. */
function normalizeDataFields(data: Record<string, unknown>): Partial<NormalizedMarketData["data"]> {
  return {
    last_price: numericField(data.last_price),
    mark_price: numericField(data.mark_price),
    index_price: numericField(data.index_price),
    volume_24h: numericField(data.volume_24h),
    turnover_24h: numericField(data.turnover_24h),
    open_interest: numericField(data.open_interest),
    funding_rate: numericField(data.funding_rate),
    next_funding_ts: numericField(data.next_funding_ts),
    bid_price: numericField(data.bid_price),
    ask_price: numericField(data.ask_price)
  };
}

export function emit(
  options: AdapterOptions,
  handler: MarketDataHandler,
  exchange: ExchangeName,
  symbol: string,
  base: string,
  dataType: DataType,
  data: unknown,
  transport: "rest" | "websocket",
  channel: string,
  endpoint: string,
  exchangeTs?: unknown
): void {
  handler(normalizeMarketData({
    instrument: makeInstrument(exchange, symbol, base),
    dataType,
    exchangeTs: numTs(exchangeTs),
    recvTs: Date.now(),
    nodeId: options.nodeId,
    source: { transport, channel, endpoint },
    data: normalizeDataFields(asObject(data))
  }));
}
export function baseFromUsdt(symbol: string): string {
  return symbol.replace(/[-_]?USDT(?:[-_]SWAP)?$/i, "").replace(/[-_]/g, "").toUpperCase();
}
export async function rest<T>(options: AdapterOptions, url: string): Promise<T> {
  if (!options.fetchJson) throw new Error("Adapter requires fetchJson from A-2a network layer");
  return options.fetchJson<T>(url);
}
export function baseUrl(options: AdapterOptions, fallback: string): string {
  return (options.restBaseUrl || fallback).replace(/\/$/, "");
}

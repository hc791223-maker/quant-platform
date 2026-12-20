import type { Agent as HttpsAgent } from "node:https";
import type { NormalizedMarketData } from "../core/normalizer.js";

export interface AdapterOptions {
  nodeId: string;
  symbols: string[];
  maxSymbolsPerSubscription: number;
  wsAgent?: HttpsAgent;
  restBaseUrl?: string;
  fetchJson?: <T>(url: string, init?: RequestInit) => Promise<T>;
}
export type MarketDataHandler = (record: NormalizedMarketData) => void;
export interface ExchangeAdapter {
  readonly exchange: string;
  connect(handler: MarketDataHandler): Promise<() => Promise<void>>;
}

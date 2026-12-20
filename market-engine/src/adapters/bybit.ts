import type { ExchangeAdapter, AdapterOptions, MarketDataHandler } from "./types.js";
import { asArray, asObject, baseUrl, emit, rest } from "./adapter-utils.js";
import { startResilientWs } from "./resilient-ws.js";

const WS = "wss://stream.bybit.com/v5/public/linear";
const REST = "https://api.bybit.com";
type State = Record<string, unknown>;
export class BybitAdapter implements ExchangeAdapter {
  readonly exchange = "bybit";
  constructor(private readonly options: AdapterOptions) {}

  async connect(handler: MarketDataHandler): Promise<() => Promise<void>> {
    const base = baseUrl(this.options, REST);
    const symbols = this.options.symbols;
    const state = new Map<string, State>();
    const topics = symbols.map(s => `tickers.${s}`);
    const chunk = Math.max(1, this.options.maxSymbolsPerSubscription);
    const closeWs = startResilientWs({
      name: "BYBIT", url: WS, options: this.options, heartbeatMs: 20000, silentMs: 45000,
      subscribe: ws => {
        for (let i = 0; i < topics.length; i += chunk) ws.send(JSON.stringify({ op: "subscribe", args: topics.slice(i, i + chunk) }));
      },
      heartbeat: ws => ws.send(JSON.stringify({ op: "ping" })),
      onMessage: raw => {
        const msg = asObject(JSON.parse(raw.toString()));
        if (msg.op === "pong" || msg.ret_msg === "pong") return;
        const topic = String(msg.topic ?? "");
        if (!topic.startsWith("tickers.")) return;
        const items = Array.isArray(msg.data) ? msg.data.map(asObject) : [asObject(msg.data)];
        for (const delta of items) {
          const symbol = String(delta.symbol ?? topic.slice("tickers.".length));
          if (!symbol) continue;
          // Bybit ticker is snapshot + delta: absent fields mean unchanged, never overwrite with null.
          const merged = { ...(state.get(symbol) ?? {}), ...delta };
          state.set(symbol, merged);
          emit(this.options, handler, "bybit", symbol, symbol.replace(/USDT$/i, ""), "ticker", {
            last_price: merged.lastPrice, mark_price: merged.markPrice, index_price: merged.indexPrice,
            volume_24h: merged.volume24h, turnover_24h: merged.turnover24h,
            open_interest: merged.openInterest, funding_rate: merged.fundingRate,
            next_funding_ts: merged.nextFundingTime, bid_price: merged.bid1Price, ask_price: merged.ask1Price
          }, "websocket", topic, WS, msg.ts);
        }
      }
    });

    let stopped = false;
    let busy = false;
    const poll = async () => {
      if (stopped || busy) return;
      busy = true;
      try {
        const raw = await rest<unknown>(this.options, `${base}/v5/market/tickers?category=linear`);
        const root = asObject(raw);
        if (Number(root.retCode) !== 0) throw new Error(`Bybit retCode=${String(root.retCode)} ${String(root.retMsg ?? "")}`);
        for (const x of asArray(asObject(root.result).list)) {
          const symbol = String(x.symbol ?? "");
          if (!symbol.endsWith("USDT")) continue;
          emit(this.options, handler, "bybit", symbol, symbol.slice(0, -4), "ticker", {
            last_price: x.lastPrice, mark_price: x.markPrice, index_price: x.indexPrice,
            volume_24h: x.volume24h, turnover_24h: x.turnover24h,
            open_interest: x.openInterest, funding_rate: x.fundingRate,
            next_funding_ts: x.nextFundingTime, bid_price: x.bid1Price, ask_price: x.ask1Price
          }, "rest", "tickers", "/v5/market/tickers?category=linear", root.time);
        }
      } catch (error) { console.error("[BYBIT][REST] backfill failed", error); }
      finally { busy = false; }
    };
    void poll();
    const timer = setInterval(() => void poll(), 15000);
    return async () => { stopped = true; clearInterval(timer); await closeWs(); };
  }
}

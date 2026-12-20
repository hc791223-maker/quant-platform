import type { ExchangeAdapter, AdapterOptions, MarketDataHandler } from "./types.js";
import { asArray, asObject, baseUrl, emit, rest } from "./adapter-utils.js";
import { startResilientWs } from "./resilient-ws.js";

const WS = "wss://fx-ws.gateio.ws/v4/ws/usdt";
const REST = "https://api.gateio.ws/api/v4";
export class GateAdapter implements ExchangeAdapter {
  readonly exchange = "gate";
  constructor(private readonly options: AdapterOptions) {}

  async connect(handler: MarketDataHandler): Promise<() => Promise<void>> {
    const base = baseUrl(this.options, REST);
    const symbols = this.options.symbols;
    const chunk = Math.max(1, this.options.maxSymbolsPerSubscription);
    const closeWs = startResilientWs({
      name: "GATE", url: WS, options: this.options, heartbeatMs: 20000, silentMs: 45000,
      subscribe: ws => {
        for (let i = 0; i < symbols.length; i += chunk) {
          ws.send(JSON.stringify({ time: Math.floor(Date.now() / 1000), channel: "futures.tickers", event: "subscribe", payload: symbols.slice(i, i + chunk) }));
        }
      },
      heartbeat: ws => ws.send(JSON.stringify({ time: Math.floor(Date.now() / 1000), channel: "futures.ping" })),
      onMessage: raw => {
        const msg = asObject(JSON.parse(raw.toString()));
        if (msg.channel !== "futures.tickers" || msg.event !== "update") return;
        for (const x of asArray(msg.result)) {
          const symbol = String(x.contract ?? "");
          if (!symbol.endsWith("_USDT")) continue;
          const baseAsset = symbol.slice(0, -5);
          const ts = x.t ?? msg.time_ms ?? msg.time;
          emit(this.options, handler, "gate", symbol, baseAsset, "ticker", {
            last_price: x.last, mark_price: x.mark_price, index_price: x.index_price,
            volume_24h: x.volume_24h_base, turnover_24h: x.volume_24h_quote,
            open_interest: x.total_size, funding_rate: x.funding_rate,
            bid_price: x.highest_bid, ask_price: x.lowest_ask
          }, "websocket", "futures.tickers", WS, ts);
          if (x.funding_rate !== undefined) emit(this.options, handler, "gate", symbol, baseAsset, "funding_rate", {
            funding_rate: x.funding_rate
          }, "websocket", "futures.tickers", WS, ts);
          if (x.mark_price !== undefined) emit(this.options, handler, "gate", symbol, baseAsset, "mark_price", {
            mark_price: x.mark_price, index_price: x.index_price
          }, "websocket", "futures.tickers", WS, ts);
          if (x.total_size !== undefined) emit(this.options, handler, "gate", symbol, baseAsset, "open_interest", {
            open_interest: x.total_size
          }, "websocket", "futures.tickers", WS, ts);
        }
      }
    });

    let stopped = false;
    let busy = false;
    const poll = async () => {
      if (stopped || busy) return;
      busy = true;
      try {
        const raw = await rest<unknown>(this.options, `${base}/futures/usdt/tickers`);
        for (const x of asArray(raw)) {
          const symbol = String(x.contract ?? "");
          if (!symbol.endsWith("_USDT")) continue;
          const baseAsset = symbol.slice(0, -5);
          emit(this.options, handler, "gate", symbol, baseAsset, "ticker", {
            last_price: x.last, mark_price: x.mark_price, index_price: x.index_price,
            volume_24h: x.volume_24h_base, turnover_24h: x.volume_24h_quote,
            open_interest: x.total_size, funding_rate: x.funding_rate,
            bid_price: x.highest_bid, ask_price: x.lowest_ask
          }, "rest", "futures.tickers", "/futures/usdt/tickers", x.t ?? x.time);
        }
      } catch (error) { console.error("[GATE][REST] backfill failed", error); }
      finally { busy = false; }
    };
    void poll();
    const timer = setInterval(() => void poll(), 15000);
    return async () => { stopped = true; clearInterval(timer); await closeWs(); };
  }
}

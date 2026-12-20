import type { ExchangeAdapter, AdapterOptions, MarketDataHandler } from "./types.js";
import { asArray, asObject, baseUrl, emit, rest } from "./adapter-utils.js";
import { startResilientWs } from "./resilient-ws.js";

const WS = "wss://ws.bitget.com/v2/ws/public";
const REST = "https://api.bitget.com";
export class BitgetAdapter implements ExchangeAdapter {
  readonly exchange = "bitget";
  constructor(private readonly options: AdapterOptions) {}

  async connect(handler: MarketDataHandler): Promise<() => Promise<void>> {
    const base = baseUrl(this.options, REST);
    const args = this.options.symbols.map(symbol => ({ instType: "USDT-FUTURES", channel: "ticker", instId: symbol }));
    const chunk = Math.max(1, this.options.maxSymbolsPerSubscription);
    const closeWs = startResilientWs({
      name: "BITGET", url: WS, options: this.options, heartbeatMs: 25000, silentMs: 50000,
      subscribe: ws => {
        for (let i = 0; i < args.length; i += chunk) ws.send(JSON.stringify({ op: "subscribe", args: args.slice(i, i + chunk) }));
      },
      heartbeat: ws => ws.send("ping"),
      onMessage: raw => {
        const text = raw.toString();
        if (text === "pong") return;
        const msg = asObject(JSON.parse(text));
        if (msg.event || !msg.arg) return;
        const arg = asObject(msg.arg);
        if (arg.channel !== "ticker") return;
        for (const x of asArray(msg.data)) {
          const symbol = String(x.instId ?? arg.instId ?? "");
          if (!symbol.endsWith("USDT")) continue;
          const ts = x.ts;
          const channel = "ticker";
          emit(this.options, handler, "bitget", symbol, symbol.slice(0, -4), "ticker", {
            last_price: x.lastPr, mark_price: x.markPrice, index_price: x.indexPrice,
            volume_24h: x.baseVolume, turnover_24h: x.quoteVolume,
            open_interest: x.openInterest ?? x.holdingAmount, funding_rate: x.fundingRate,
            next_funding_ts: x.nextFundingTime, bid_price: x.bidPr, ask_price: x.askPr
          }, "websocket", channel, WS, ts);
          if (x.fundingRate !== undefined) emit(this.options, handler, "bitget", symbol, symbol.slice(0, -4), "funding_rate", {
            funding_rate: x.fundingRate, next_funding_ts: x.nextFundingTime
          }, "websocket", channel, WS, ts);
          if (x.markPrice !== undefined) emit(this.options, handler, "bitget", symbol, symbol.slice(0, -4), "mark_price", {
            mark_price: x.markPrice, index_price: x.indexPrice
          }, "websocket", channel, WS, ts);
          if (x.openInterest !== undefined || x.holdingAmount !== undefined) emit(this.options, handler, "bitget", symbol, symbol.slice(0, -4), "open_interest", {
            open_interest: x.openInterest ?? x.holdingAmount
          }, "websocket", channel, WS, ts);
        }
      }
    });

    let stopped = false;
    let busy = false;
    const poll = async () => {
      if (stopped || busy) return;
      busy = true;
      try {
        const raw = await rest<unknown>(this.options, `${base}/api/v2/mix/market/tickers?productType=USDT-FUTURES`);
        const root = asObject(raw);
        if (String(root.code ?? "00000") !== "00000") throw new Error(`Bitget code=${String(root.code)} ${String(root.msg ?? "")}`);
        for (const x of asArray(root.data)) {
          const symbol = String(x.symbol ?? "");
          if (!symbol.endsWith("USDT")) continue;
          emit(this.options, handler, "bitget", symbol, symbol.slice(0, -4), "ticker", {
            last_price: x.lastPr, mark_price: x.markPrice, index_price: x.indexPrice,
            volume_24h: x.baseVolume, turnover_24h: x.quoteVolume,
            open_interest: x.openInterest ?? x.holdingAmount, funding_rate: x.fundingRate,
            next_funding_ts: x.nextFundingTime, bid_price: x.bidPr, ask_price: x.askPr
          }, "rest", "tickers", "/api/v2/mix/market/tickers?productType=USDT-FUTURES", x.ts);
        }
      } catch (error) { console.error("[BITGET][REST] backfill failed", error); }
      finally { busy = false; }
    };
    void poll();
    const timer = setInterval(() => void poll(), 15000);
    return async () => { stopped = true; clearInterval(timer); await closeWs(); };
  }
}

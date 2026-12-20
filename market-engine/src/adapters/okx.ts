import type { ExchangeAdapter, AdapterOptions, MarketDataHandler } from "./types.js";
import { asArray, asObject, baseFromUsdt, baseUrl, emit, rest } from "./adapter-utils.js";
import { startResilientWs } from "./resilient-ws.js";

const WS = "wss://ws.okx.com:8443/ws/v5/public";
const REST = "https://www.okx.com";
export class OkxAdapter implements ExchangeAdapter {
  readonly exchange = "okx";
  constructor(private readonly options: AdapterOptions) {}

  async connect(handler: MarketDataHandler): Promise<() => Promise<void>> {
    const base = baseUrl(this.options, REST);
    const symbols = this.options.symbols;
    const args = symbols.flatMap(instId => [
      { channel: "tickers", instId },
      { channel: "open-interest", instId },
      { channel: "funding-rate", instId }
    ]);
    const chunkSize = Math.max(1, this.options.maxSymbolsPerSubscription) * 3;
    const instrumentBase = new Map(symbols.map(s => [s, baseFromUsdt(s)]));

    const closeWs = startResilientWs({
      name: "OKX", url: WS, options: this.options, heartbeatMs: 20000, silentMs: 40000,
      subscribe: ws => {
        for (let i = 0; i < args.length; i += chunkSize) {
          ws.send(JSON.stringify({ id: String(i), op: "subscribe", args: args.slice(i, i + chunkSize) }));
        }
      },
      heartbeat: ws => ws.send("ping"),
      onMessage: raw => {
        const text = raw.toString();
        if (text === "pong") return;
        const msg = asObject(JSON.parse(text));
        const arg = asObject(msg.arg);
        const channel = String(arg.channel ?? "");
        for (const item of asArray(msg.data)) {
          const symbol = String(item.instId ?? arg.instId ?? "");
          const asset = instrumentBase.get(symbol) ?? baseFromUsdt(symbol);
          if (!symbol || !asset) continue;
          const ts = item.ts;
          const sourceChannel = `okx:${channel}`;
          if (channel === "tickers") emit(this.options, handler, "okx", symbol, asset, "ticker", {
            last_price: item.last, volume_24h: item.vol24h, turnover_24h: item.volCcy24h,
            bid_price: item.bidPx, ask_price: item.askPx
          }, "websocket", sourceChannel, WS, ts);
          else if (channel === "open-interest") emit(this.options, handler, "okx", symbol, asset, "open_interest", {
            open_interest: item.oiCcy ?? item.oi
          }, "websocket", sourceChannel, WS, ts);
          else if (channel === "funding-rate") emit(this.options, handler, "okx", symbol, asset, "funding_rate", {
            funding_rate: item.fundingRate, next_funding_ts: item.nextFundingTime
          }, "websocket", sourceChannel, WS, ts);
        }
      }
    });

    // REST bulk backfill for ticker + OI; funding remains sourced from the WS channel.
    let stopped = false;
    let busy = false;
    const poll = async () => {
      if (stopped || busy) return;
      busy = true;
      try {
        const [tickerRaw, oiRaw] = await Promise.all([
          rest<unknown>(this.options, `${base}/api/v5/market/tickers?instType=SWAP`),
          rest<unknown>(this.options, `${base}/api/v5/public/open-interest?instType=SWAP`)
        ]);
        const tickers = asArray(asObject(tickerRaw).data);
        for (const x of tickers) {
          const symbol = String(x.instId ?? "");
          if (!symbol.endsWith("-USDT-SWAP")) continue;
          emit(this.options, handler, "okx", symbol, baseFromUsdt(symbol), "ticker", {
            last_price: x.last, volume_24h: x.vol24h, turnover_24h: x.volCcy24h,
            bid_price: x.bidPx, ask_price: x.askPx
          }, "rest", "tickers", "/api/v5/market/tickers", x.ts);
        }
        for (const x of asArray(asObject(oiRaw).data)) {
          const symbol = String(x.instId ?? "");
          if (!symbol.endsWith("-USDT-SWAP")) continue;
          // oiCcy is the base-coin quantity; oi is contract count. Keep base-coin quantity where available.
          emit(this.options, handler, "okx", symbol, baseFromUsdt(symbol), "open_interest", {
            open_interest: x.oiCcy ?? x.oi
          }, "rest", "open-interest", "/api/v5/public/open-interest", x.ts);
        }
      } catch (error) { console.error("[OKX][REST] backfill failed", error); }
      finally { busy = false; }
    };
    void poll();
    const restTimer = setInterval(() => void poll(), 15000);
    return async () => { stopped = true; clearInterval(restTimer); await closeWs(); };
  }
}

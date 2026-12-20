import WebSocket from "ws";
import type { ExchangeAdapter, AdapterOptions, MarketDataHandler } from "./types.js";
import { createInstrument } from "../core/instrument.js";
import { normalizeMarketData } from "../core/normalizer.js";

type Json = Record<string, any>;
const asArray = (v: unknown): Json[] => Array.isArray(v) ? v as Json[] : [];
type TsBasis = "event" | "server" | "local";

// Binance USDT perpetual adapter.
// WS first (all-market streams !ticker@arr + !markPrice@arr@1s); if the socket is unavailable, closes,
// or stays silent for 8s (measured: fstream handshakes but delivers 0 messages on some networks),
// fall back to REST full-market polling every 3s, and keep re-trying WS every 30s so it can switch back.
// exchange_ts_basis marks what exchange_ts means: "event" = exchange event time (WS), "server" = exchange server response time (REST).
export class BinanceAdapter implements ExchangeAdapter {
  readonly exchange = "binance";
  constructor(private readonly options: AdapterOptions) {}

  async connect(handler: MarketDataHandler): Promise<() => Promise<void>> {
    const base = this.options.restBaseUrl ?? "https://fapi.binance.com";
    const fetchJson = this.options.fetchJson;
    if (!fetchJson) throw new Error("BinanceAdapter requires fetchJson");
    const wsUrl = "wss://fstream.binance.com/stream?streams=!ticker@arr/!markPrice@arr@1s";
    const silenceMs = 8000;
    const reconnectMs = 30000;

    let stopped = false;
    let ws: WebSocket | null = null;
    let restTimer: NodeJS.Timeout | null = null;
    let watchdog: NodeJS.Timeout | null = null;
    let reconnectTimer: NodeJS.Timeout | null = null;
    let lastWsMessage = 0;
    let wsOpenedAt = 0;
    let restMode = false;

    const emit = (
      symbol: string,
      type: "ticker" | "mark_price" | "funding_rate",
      ts: number,
      data: Record<string, unknown>,
      transport: "websocket" | "rest",
      channel: string,
      basis: TsBasis,
      endpoint?: string
    ) => {
      const instrument = createInstrument("binance", symbol, "USDT-PERP");
      handler(normalizeMarketData({
        instrument, dataType: type,
        exchangeTs: Number.isFinite(ts) && ts > 0 ? ts : null,
        exchangeTsBasis: Number.isFinite(ts) && ts > 0 ? basis : "local",
        recvTs: Date.now(), nodeId: this.options.nodeId,
        source: { transport, channel, ...(endpoint ? { endpoint } : {}) }, data
      }));
    };

    const pollRest = async () => {
      if (stopped) return;
      try {
        const [tickers, premiums] = await Promise.all([
          fetchJson<Json[]>(`${base}/fapi/v1/ticker/24hr`),
          fetchJson<Json[]>(`${base}/fapi/v1/premiumIndex`)
        ]);
        const serverTs = Number(asArray(premiums)[0]?.time) || Date.now();
        for (const t of asArray(tickers)) {
          const symbol = String(t.symbol ?? "");
          if (!symbol.endsWith("USDT")) continue;
          emit(symbol, "ticker", serverTs, {
            last_price: t.lastPrice, volume_24h: t.volume, turnover_24h: t.quoteVolume
          }, "rest", "ticker/24hr", "server", "/fapi/v1/ticker/24hr");
        }
        for (const p of asArray(premiums)) {
          const symbol = String(p.symbol ?? "");
          if (!symbol.endsWith("USDT")) continue;
          const ts = Number(p.time ?? 0) || serverTs;
          emit(symbol, "mark_price", ts, {
            mark_price: p.markPrice, index_price: p.indexPrice,
            funding_rate: p.lastFundingRate, next_funding_ts: p.nextFundingTime
          }, "rest", "premiumIndex", "server", "/fapi/v1/premiumIndex");
          emit(symbol, "funding_rate", ts, {
            funding_rate: p.lastFundingRate, next_funding_ts: p.nextFundingTime
          }, "rest", "premiumIndex", "server", "/fapi/v1/premiumIndex");
        }
        restMode = true;
      } catch (error) {
        console.error("[BINANCE][REST fallback] poll failed:", error instanceof Error ? error.message : error);
      }
    };

    const startRest = () => {
      if (restTimer || stopped) return;
      console.warn("[BINANCE] WS silent/closed; REST full-market polling active (3s)");
      restMode = true;
      void pollRest();
      restTimer = setInterval(() => void pollRest(), 3000);
    };
    const stopRest = () => {
      if (restTimer) clearInterval(restTimer);
      restTimer = null;
      restMode = false;
      console.log("[BINANCE] WS recovered; REST polling stopped");
    };

    const handleMessage = (raw: WebSocket.RawData) => {
      lastWsMessage = Date.now();
      if (restMode) stopRest();
      try {
        const msg = JSON.parse(raw.toString()) as Json;
        const channel = String(msg.stream ?? "");
        for (const item of asArray(msg.data)) {
          const symbol = String(item.s ?? "");
          if (!symbol.endsWith("USDT")) continue;
          const ts = Number(item.E ?? 0) || Date.now();
          if (channel === "!ticker@arr") {
            emit(symbol, "ticker", ts, {
              last_price: item.c, volume_24h: item.v, turnover_24h: item.q
            }, "websocket", channel, "event");
          } else if (channel === "!markPrice@arr@1s") {
            emit(symbol, "mark_price", ts, {
              mark_price: item.p, index_price: item.i,
              funding_rate: item.r, next_funding_ts: item.T
            }, "websocket", channel, "event");
            emit(symbol, "funding_rate", ts, {
              funding_rate: item.r, next_funding_ts: item.T
            }, "websocket", channel, "event");
          }
        }
      } catch (error) { console.error("[BINANCE] parse error:", error instanceof Error ? error.message : error); }
    };

    const scheduleReconnect = () => {
      if (reconnectTimer || stopped) return;
      reconnectTimer = setInterval(() => {
        if (stopped) return;
        if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;
        try {
          const socket = new WebSocket(wsUrl, this.options.wsAgent ? { agent: this.options.wsAgent } : {});
          ws = socket;
          attach(socket);
          console.log("[BINANCE] WS reconnect attempt");
        } catch (error) {
          console.warn("[BINANCE] WS reconnect create failed:", error instanceof Error ? error.message : error);
        }
      }, reconnectMs);
    };

    const attach = (socket: WebSocket) => {
      socket.on("open", () => {
        wsOpenedAt = Date.now();
        lastWsMessage = 0;
        console.log("[BINANCE] WS connected");
      });
      socket.on("message", handleMessage);
      socket.on("error", error => console.warn("[BINANCE] WS error:", error instanceof Error ? error.message : error));
      socket.on("close", (code) => {
        if (stopped) return;
        console.warn(`[BINANCE] WS closed (code=${code}); REST fallback + reconnect every ${reconnectMs / 1000}s`);
        startRest();
        scheduleReconnect();
      });
    };

    wsOpenedAt = Date.now(); // anchor for the very first watchdog window (covers "opens but never sends a message")
    try {
      const socket = new WebSocket(wsUrl, this.options.wsAgent ? { agent: this.options.wsAgent } : {});
      ws = socket;
      attach(socket);
    } catch (error) {
      console.warn("[BINANCE] WS create failed; REST only:", error instanceof Error ? error.message : error);
      startRest();
      scheduleReconnect();
    }

    if (ws && ws.readyState === WebSocket.CONNECTING) {
      await new Promise<void>((resolve) => {
        const timeout = setTimeout(() => resolve(), 12000);
        ws!.once("open", () => { clearTimeout(timeout); resolve(); });
        ws!.once("error", () => { clearTimeout(timeout); resolve(); });
      });
    }
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      console.warn("[BINANCE] WS initial connection unavailable; REST fallback active");
      startRest();
      scheduleReconnect();
    }

    watchdog = setInterval(() => {
      if (stopped) return;
      const anchor = lastWsMessage || wsOpenedAt;
      if (anchor > 0 && Date.now() - anchor > silenceMs) {
        startRest();
        if (ws && ws.readyState === WebSocket.OPEN && Date.now() - anchor > silenceMs * 2) {
          console.warn("[BINANCE] WS silent >16s; terminating dead socket to force reconnect");
          try { ws.terminate(); } catch { /* ignore */ }
        }
      }
    }, 1000);

    return async () => {
      stopped = true;
      if (watchdog) clearInterval(watchdog);
      if (restTimer) clearInterval(restTimer);
      if (reconnectTimer) clearInterval(reconnectTimer);
      if (ws && ws.readyState !== WebSocket.CLOSED) {
        await new Promise<void>(resolve => {
          const timeout = setTimeout(resolve, 3000);
          ws!.once("close", () => { clearTimeout(timeout); resolve(); });
          try { ws!.close(); } catch { resolve(); }
        });
      }
    };
  }
}
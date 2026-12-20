import WebSocket from "ws";
import type { AdapterOptions } from "./types.js";

export interface ResilientWsConfig {
  name: string;
  url: string;
  options: AdapterOptions;
  subscribe(ws: WebSocket): void;
  onMessage(raw: WebSocket.RawData): void;
  heartbeat?: (ws: WebSocket) => void;
  heartbeatMs?: number;
  silentMs?: number;
  /** Called after every successful websocket open; reconnect=false on the first open of this process. */
  onOpen?: (ws: WebSocket, reconnect: boolean) => void;
  /** Called when the socket closes (before the reconnect delay). */
  onClose?: () => void;
}

/** Owns the socket lifecycle. A single exchange failing never affects other adapters. */
export function startResilientWs(config: ResilientWsConfig): () => Promise<void> {
  let stopped = false;
  let socket: WebSocket | null = null;
  let retryTimer: NodeJS.Timeout | null = null;
  let heartbeatTimer: NodeJS.Timeout | null = null;
  let watchdogTimer: NodeJS.Timeout | null = null;
  let attempt = 0;
  let lastMessageAt = 0;
  let openedOnce = false;
  let closeResolve: (() => void) | undefined;
  const done = new Promise<void>(resolve => { closeResolve = resolve; });

  const clearSocketTimers = () => {
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    if (watchdogTimer) clearInterval(watchdogTimer);
    heartbeatTimer = null;
    watchdogTimer = null;
  };

  const schedule = () => {
    if (stopped || retryTimer) return;
    clearSocketTimers();
    const delay = Math.min(60000, 1000 * 2 ** Math.min(attempt, 6)) + Math.floor(Math.random() * 500);
    attempt++;
    console.warn(`[${config.name}] reconnect in ${delay}ms`);
    retryTimer = setTimeout(() => { retryTimer = null; open(); }, delay);
  };

  const open = () => {
    if (stopped) return;
    const wsOptions = config.options.wsAgent ? { agent: config.options.wsAgent } : {};
    const ws = new WebSocket(config.url, wsOptions);
    socket = ws;
    let opened = false;
    const connectTimeout = setTimeout(() => {
      if (!opened && ws.readyState !== WebSocket.CLOSED) ws.terminate();
    }, 12000);

    ws.once("open", () => {
      opened = true;
      clearTimeout(connectTimeout);
      attempt = 0;
      lastMessageAt = Date.now();
      console.log(`[${config.name}] websocket connected: ${config.url}`);
      try { config.onOpen?.(ws, openedOnce); } catch { /* listener errors must not break the socket */ }
      openedOnce = true;
      try { config.subscribe(ws); } catch (error) { console.error(`[${config.name}] subscribe failed`, error); ws.terminate(); return; }
      if (config.heartbeat) {
        heartbeatTimer = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            try { config.heartbeat?.(ws); } catch { ws.terminate(); }
          }
        }, config.heartbeatMs ?? 20000);
      }
      watchdogTimer = setInterval(() => {
        if (Date.now() - lastMessageAt > (config.silentMs ?? 45000)) {
          console.warn(`[${config.name}] websocket silent; reconnecting`);
          ws.terminate();
        }
      }, 3000);
    });
    ws.on("message", raw => {
      lastMessageAt = Date.now();
      try { config.onMessage(raw); }
      catch (error) { console.error(`[${config.name}] message handler error`, error); }
    });
    ws.on("error", error => console.error(`[${config.name}] websocket error`, error));
    ws.once("close", () => {
      clearTimeout(connectTimeout);
      clearSocketTimers();
      if (socket === ws) socket = null;
      try { config.onClose?.(); } catch { /* ignore */ }
      if (!stopped) schedule();
    });
  };

  open();
  return async () => {
    if (stopped) return done;
    stopped = true;
    if (retryTimer) clearTimeout(retryTimer);
    retryTimer = null;
    clearSocketTimers();
    const ws = socket;
    if (ws && ws.readyState !== WebSocket.CLOSED) {
      await new Promise<void>(resolve => {
        const timer = setTimeout(() => { ws.terminate(); resolve(); }, 3000);
        ws.once("close", () => { clearTimeout(timer); resolve(); });
        ws.close(1000, "collector shutdown");
      });
    }
    closeResolve?.();
    return done;
  };
}

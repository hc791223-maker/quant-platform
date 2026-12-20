import { HttpsProxyAgent } from "https-proxy-agent";
import { ProxyAgent } from "undici";
import type { Agent as HttpsAgent } from "node:https";

export interface ProxyConfig {
  proxy?: string | null;
}
export interface NetworkClients {
  proxyUrl: string | null;
  wsAgent?: HttpsAgent;
  dispatcher?: ProxyAgent;
  fetchJson<T>(url: string, init?: RequestInit): Promise<T>;
  close(): Promise<void>;
}

export function resolveProxy(config: ProxyConfig): string | null {
  const value = process.env.HTTPS_PROXY ??
    process.env.https_proxy ??
    process.env.HTTP_PROXY ??
    process.env.http_proxy ??
    config.proxy ??
    null;
  return value?.trim() || null;
}

export function createNetworkClients(config: ProxyConfig): NetworkClients {
  const proxyUrl = resolveProxy(config);
  const wsAgent = proxyUrl ? new HttpsProxyAgent(proxyUrl) : undefined;
  const dispatcher = proxyUrl ? new ProxyAgent(proxyUrl) : undefined;

  return {
    proxyUrl,
    wsAgent,
    dispatcher,
    async fetchJson<T>(url: string, init: RequestInit = {}): Promise<T> {
      const response = await fetch(url, {
        ...init,
        ...(dispatcher ? { dispatcher } as RequestInit : {})
      });
      if (!response.ok) {
        throw new Error(`HTTP ${response.status} ${response.statusText}: ${url}`);
      }
      return await response.json() as T;
    },
    async close() {
      await dispatcher?.close();
      wsAgent?.destroy();
    }
  };
}

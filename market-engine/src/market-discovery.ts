import type { NetworkClients } from "./network/proxy.js";

export interface DiscoveredMarket {
  exchange: "binance" | "okx" | "bybit" | "bitget" | "gate";
  symbol: string;
  base: string;
  quote: string;
}

type AnyObject = Record<string, any>;
const arr = (v: unknown): AnyObject[] => Array.isArray(v) ? v as AnyObject[] : [];

export async function discoverMarkets(network: NetworkClients): Promise<Record<string, DiscoveredMarket[]>> {
  const result: Record<string, DiscoveredMarket[]> = {};
  const run = async (name: string, fn: () => Promise<DiscoveredMarket[]>) => {
    try { result[name] = await fn(); console.log(`[DISCOVERY] ${name}: ${result[name].length} USDT perpetual contracts`); }
    catch (e) { result[name] = []; console.error(`[DISCOVERY] ${name} failed:`, e); }
  };

  await Promise.all([
    run("binance", async () => {
      const d = await network.fetchJson<AnyObject>("https://fapi.binance.com/fapi/v1/exchangeInfo");
      return arr(d.symbols).filter(x => x.status === "TRADING" && x.contractType === "PERPETUAL" && x.quoteAsset === "USDT" && x.marginAsset === "USDT")
        .map(x => ({ exchange: "binance", symbol: String(x.symbol), base: String(x.baseAsset), quote: "USDT" }));
    }),
    run("okx", async () => {
      const d = await network.fetchJson<AnyObject>("https://www.okx.com/api/v5/public/instruments?instType=SWAP");
      return arr(d.data).filter(x => x.state === "live" && String(x.settleCcy) === "USDT")
        .map(x => ({ exchange: "okx", symbol: String(x.instId), base: String(x.ctValCcy || String(x.instId).split("-")[0]), quote: "USDT" }));
    }),
    run("bybit", async () => {
      const all: AnyObject[] = [];
      let cursor = "";
      for (let page = 0; page < 20; page++) {
        const url = `https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
        const d = await network.fetchJson<AnyObject>(url);
        all.push(...arr(d.result?.list));
        cursor = String(d.result?.nextPageCursor ?? "");
        if (!cursor) break;
      }
      return all.filter(x => x.status === "Trading" && x.quoteCoin === "USDT" && x.contractType === "LinearPerpetual")
        .map(x => ({ exchange: "bybit", symbol: String(x.symbol), base: String(x.baseCoin), quote: "USDT" }));
    }),
    run("bitget", async () => {
      const d = await network.fetchJson<AnyObject>("https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES");
      return arr(d.data).filter(x => x.symbolStatus === "normal" || x.symbolStatus === "listed")
        .map(x => ({ exchange: "bitget", symbol: String(x.symbol), base: String(x.baseCoin), quote: "USDT" }));
    }),
    run("gate", async () => {
      const d = await network.fetchJson<AnyObject[]>("https://api.gateio.ws/api/v4/futures/usdt/contracts");
      return arr(d).filter(x => !x.in_delisting)
        .map(x => ({ exchange: "gate", symbol: String(x.name), base: String(x.name).split("_")[0], quote: "USDT" }));
    })
  ]);
  return result;
}

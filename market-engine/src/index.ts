import { readFile, mkdir, writeFile } from "node:fs/promises";
import { existsSync, rmSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createNetworkClients } from "./network/proxy.js";
import { discoverMarkets } from "./market-discovery.js";
import { BinanceAdapter } from "./adapters/binance.js";
import { OkxAdapter } from "./adapters/okx.js";
import { BybitAdapter } from "./adapters/bybit.js";
import { BitgetAdapter } from "./adapters/bitget.js";
import { GateAdapter } from "./adapters/gate.js";
import type { ExchangeAdapter } from "./adapters/types.js";
import type { NormalizedMarketData } from "./core/normalizer.js";
import { applyQuality } from "./core/quality.js";
import { SnapshotEngine, type MarketSnapshot } from "./core/snapshot.js";
import { ManifestManager } from "./core/manifest.js";
import { JsonlWriter } from "./storage/jsonl.js";
import { archiveSnapshot, cleanupHistory } from "./storage/archive.js";

interface AppConfig {
  node: { id: string };
  proxy?: string | null;
  collection: {
    snapshot_interval_ms: number;
    stale_threshold_ms: number;
    history_interval_ms: number;
    jsonl_flush_interval_ms: number;
    raw_sample_interval_ms?: number;
    raw_retention_days?: number;
    history_retention_days?: number;
    manifest_history_limit?: number;
    max_symbols_per_subscription: number;
  };
  exchanges: Record<string, { enabled: boolean; ws: string; rest: string }>;
}

const here = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(here, "..");
const configPath = path.resolve(projectRoot, "..", "config", "exchanges.json");
const config = JSON.parse(await readFile(configPath, "utf8")) as AppConfig;
const dataDir = path.resolve(projectRoot, "data");
const latestDir = path.join(dataDir, "latest");
const historyDir = path.join(dataDir, "history");
const manifest = new ManifestManager(
  path.join(dataDir, "manifest.json"),
  config.collection.manifest_history_limit ?? 500
);
const snapshot = new SnapshotEngine(config.node.id);
const network = createNetworkClients({ proxy: config.proxy ?? undefined });
const jsonl = new JsonlWriter(
  path.join(dataDir, "raw"),
  config.collection.jsonl_flush_interval_ms,
  config.collection.raw_sample_interval_ms ?? 5000,
  config.collection.raw_retention_days ?? 7
);

let stopping = false;
let snapshotTimer: NodeJS.Timeout | null = null;
let historyTimer: NodeJS.Timeout | null = null;
let snapshotWrite: Promise<void> | null = null;
const stopFunctions: Array<() => Promise<void>> = [];

function onRecord(record: NormalizedMarketData): void {
  applyQuality(record, config.collection.stale_threshold_ms);
  snapshot.update(record);
  jsonl.write(record);
}

function makeExchangeSnapshot(full: MarketSnapshot, exchange: string): MarketSnapshot | null {
  const value = full.exchanges[exchange];
  if (!value) return null;
  return {
    schema_version: full.schema_version,
    snapshot_id: `${full.snapshot_id}-${exchange}`,
    node_id: full.node_id,
    created_at: full.created_at,
    exchanges: { [exchange]: value }
  };
}

async function writeSnapshot(type: "latest" | "history"): Promise<void> {
  if (snapshotWrite) {
    await snapshotWrite;
    if (type === "latest") return;
  }
  snapshotWrite = (async () => {
    const full = snapshot.getLatest();
    await mkdir(latestDir, { recursive: true });
    const index: {
      schema_version: "1.0.0";
      snapshot_id: string;
      node_id: string;
      created_at: number;
      exchanges: Record<string, { file: string; record_count: number; instrument_count: number }>;
    } = {
      schema_version: "1.0.0",
      snapshot_id: full.snapshot_id,
      node_id: full.node_id,
      created_at: full.created_at,
      exchanges: {}
    };

    for (const exchange of Object.keys(full.exchanges).sort()) {
      const exchangeSnapshot = makeExchangeSnapshot(full, exchange);
      if (!exchangeSnapshot) continue;
      const json = Buffer.from(JSON.stringify(exchangeSnapshot), "utf8");
      const filename = `${exchange}.json`;
      const target = path.join(latestDir, filename);
      const temp = `${target}.tmp`;
      await writeFile(temp, json);
      const { rename, rm } = await import("node:fs/promises");
      try {
        await rename(temp, target);
      } catch {
        await rm(target, { force: true });
        await rename(temp, target);
      }
      const instrumentCount = Object.keys(exchangeSnapshot.exchanges[exchange].instruments).length;
      index.exchanges[exchange] = {
        file: `latest/${filename}`,
        record_count: exchangeSnapshot.exchanges[exchange].record_count,
        instrument_count: instrumentCount
      };
      await manifest.add(`latest/${filename}`, "latest", config.node.id, json);

      if (type === "history") {
        const archivePath = await archiveSnapshot(exchangeSnapshot, historyDir);
        const archiveBytes = await import("node:fs/promises").then(fs => fs.readFile(archivePath));
        await manifest.add(path.relative(dataDir, archivePath).replaceAll("\\", "/"), "history", config.node.id, archiveBytes);
      }
    }

    const indexBytes = Buffer.from(JSON.stringify(index, null, 2), "utf8");
    const indexPath = path.join(latestDir, "index.json");
    const indexTemp = `${indexPath}.tmp`;
    await writeFile(indexTemp, indexBytes);
    const { rename, rm } = await import("node:fs/promises");
    try {
      await rename(indexTemp, indexPath);
    } catch {
      await rm(indexPath, { force: true });
      await rename(indexTemp, indexPath);
    }
    await manifest.add("latest/index.json", "latest", config.node.id, indexBytes);
    await manifest.save();
  })();
  try {
    await snapshotWrite;
  } finally {
    snapshotWrite = null;
  }
}

async function startExchange(name: string, symbols: string[]): Promise<void> {
  if (!symbols.length) {
    console.warn(`[${name.toUpperCase()}] no discovered symbols; skipped`);
    return;
  }
  const options = {
    nodeId: config.node.id,
    symbols,
    maxSymbolsPerSubscription: config.collection.max_symbols_per_subscription,
    wsAgent: network.wsAgent,
    fetchJson: network.fetchJson,
    restBaseUrl: config.exchanges[name]?.rest
  };
  let adapter: ExchangeAdapter;
  switch (name) {
    case "binance": adapter = new BinanceAdapter(options); break;
    case "okx": adapter = new OkxAdapter(options); break;
    case "bybit": adapter = new BybitAdapter(options); break;
    case "bitget": adapter = new BitgetAdapter(options); break;
    case "gate": adapter = new GateAdapter(options); break;
    default: return;
  }

  let stopped = false;
  const loop = async () => {
    let attempt = 0;
    while (!stopped && !stopping) {
      try {
        console.log(`[${name.toUpperCase()}] connecting (${symbols.length} symbols)`);
        const close = await adapter.connect(onRecord);
        attempt = 0;
        stopFunctions.push(async () => { stopped = true; await close(); });
        while (!stopped && !stopping) await new Promise(resolve => setTimeout(resolve, 1000));
        await close();
      } catch (error) {
        attempt++;
        const delay = Math.min(60000, 1000 * (2 ** Math.min(attempt, 6))) + Math.floor(Math.random() * 500);
        console.error(`[${name.toUpperCase()}] failed; retry in ${delay}ms:`, error);
        await new Promise(resolve => setTimeout(resolve, delay));
      }
    }
  };
  void loop();
}

async function shutdown(signal: string): Promise<void> {
  if (stopping) return;
  stopping = true;
  console.log(`[SHUTDOWN] ${signal}; stopping collectors...`);
  if (snapshotTimer) clearInterval(snapshotTimer);
  if (historyTimer) clearInterval(historyTimer);
  await Promise.allSettled(stopFunctions.map(fn => fn()));
  await jsonl.close().catch(error => console.error("[SHUTDOWN] JSONL close:", error));
  await writeSnapshot("latest").catch(error => console.error("[SHUTDOWN] final snapshot:", error));
  await manifest.save().catch(error => console.error("[SHUTDOWN] manifest:", error));
  await network.close().catch(error => console.error("[SHUTDOWN] network close:", error));
  console.log("[SHUTDOWN] complete");
}

process.once("SIGINT", () => void shutdown("SIGINT").finally(() => process.exit(0)));
process.once("SIGTERM", () => void shutdown("SIGTERM").finally(() => process.exit(0)));

// Windows graceful stop: tools write runtime/stop.request instead of force-killing the process,
// so gzip/jsonl writers can flush and close properly.
const stopRequestFile = path.resolve(projectRoot, "..", "runtime", "stop.request");
setInterval(() => {
  if (existsSync(stopRequestFile)) {
    try { rmSync(stopRequestFile, { force: true }); } catch { /* ignore */ }
    void shutdown("STOP_REQUEST").finally(() => process.exit(0));
  }
}, 500).unref();

await mkdir(dataDir, { recursive: true });
await mkdir(latestDir, { recursive: true });
await manifest.load();
await cleanupHistory(historyDir, config.collection.history_retention_days ?? 30);
await jsonl.start();
console.log(`[BOOT] node=${config.node.id}; proxy=${network.proxyUrl ? "enabled" : "direct"}`);
const discovered = await discoverMarkets(network);
for (const [name, settings] of Object.entries(config.exchanges)) {
  if (!settings.enabled) continue;
  const symbols = (discovered[name] ?? []).map(x => x.symbol);
  await startExchange(name, symbols);
}

snapshotTimer = setInterval(() => {
  void writeSnapshot("latest").catch(error => console.error("[SNAPSHOT] write failed:", error));
}, Math.max(15000, config.collection.snapshot_interval_ms));
historyTimer = setInterval(() => {
  void writeSnapshot("history").catch(error => console.error("[HISTORY] archive failed:", error));
}, config.collection.history_interval_ms);

// Materialize an initial snapshot immediately so consumers need not wait for the first interval.
await writeSnapshot("latest");
console.log("[BOOT] market engine started");

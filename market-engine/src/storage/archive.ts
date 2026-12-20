import { mkdir, writeFile, readdir, stat, unlink } from "node:fs/promises";
import { gzip } from "node:zlib";
import { promisify } from "node:util";
import path from "node:path";
import type { MarketSnapshot } from "../core/snapshot.js";

const gzipAsync = promisify(gzip);

export async function archiveSnapshot(snapshot: MarketSnapshot, historyDirectory: string): Promise<string> {
  const date = new Date(snapshot.created_at);
  const directory = path.join(
    historyDirectory,
    String(date.getUTCFullYear()),
    String(date.getUTCMonth() + 1).padStart(2, "0"),
    String(date.getUTCDate()).padStart(2, "0")
  );
  await mkdir(directory, { recursive: true });
  const safeNode = snapshot.node_id.replace(/[^a-zA-Z0-9_-]/g, "_");
  const exchange = Object.keys(snapshot.exchanges)[0] ?? "all";
  const filename = `snapshot-${safeNode}-${exchange}-${snapshot.created_at}.json.gz`;
  const filepath = path.join(directory, filename);
  const compressed = await gzipAsync(Buffer.from(JSON.stringify(snapshot), "utf8"), { level: 1 });
  await writeFile(filepath, compressed);
  return filepath;
}

export async function cleanupHistory(historyDirectory: string, retentionDays: number): Promise<number> {
  if (retentionDays <= 0) return 0;
  const cutoff = Date.now() - retentionDays * 86400000;
  let removed = 0;
  const walk = async (directory: string): Promise<void> => {
    const entries = await readdir(directory, { withFileTypes: true }).catch(() => []);
    for (const entry of entries) {
      const full = path.join(directory, entry.name);
      if (entry.isDirectory()) {
        await walk(full);
      } else if (entry.isFile() && entry.name.endsWith(".json.gz")) {
        const info = await stat(full).catch(() => null);
        if (info && info.mtimeMs < cutoff) {
          await unlink(full).catch(() => undefined);
          removed++;
        }
      }
    }
  };
  await walk(historyDirectory);
  return removed;
}

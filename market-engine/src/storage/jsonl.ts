import { createWriteStream, type WriteStream } from "node:fs";
import { readdir, mkdir, unlink } from "node:fs/promises";
import { createGzip, constants as zlibConstants, type Gzip } from "node:zlib";
import path from "node:path";
import type { NormalizedMarketData } from "../core/normalizer.js";

/**
 * Daily compressed JSONL writer.
 * Records are coalesced by exchange/instrument/data_type and sampled at most
 * once per sampleIntervalMs. SnapshotEngine still receives every observation;
 * this sampling applies only to the raw audit stream.
 */
export class JsonlWriter {
  private output: WriteStream | null = null;
  private gzip: Gzip | null = null;
  private activeDay = "";
  private readonly pending = new Map<string, NormalizedMarketData>();
  private readonly lastWrittenAt = new Map<string, number>();
  private timer: NodeJS.Timeout | null = null;
  private flushing: Promise<void> | null = null;
  private closed = false;

  constructor(
    private readonly directory: string,
    private readonly flushIntervalMs = 1000,
    private readonly sampleIntervalMs = 5000,
    private readonly retentionDays = 7
  ) {}

  async start(): Promise<void> {
    await mkdir(this.directory, { recursive: true });
    await this.cleanupExpired();
    await this.openDay(this.segmentKey(Date.now()));
    this.timer = setInterval(() => {
      void this.flush().catch(error => console.error("[JSONL] flush failed:", error));
    }, Math.max(250, this.flushIntervalMs));
  }

  write(record: NormalizedMarketData): void {
    if (this.closed) throw new Error("JsonlWriter is closed");
    const key = `${record.exchange}|${record.instrument_id}|${record.data_type}`;
    this.pending.set(key, record);
  }

  async flush(): Promise<void> {
    if (this.flushing) return this.flushing;
    this.flushing = this.flushInternal();
    try {
      await this.flushing;
    } finally {
      this.flushing = null;
    }
  }

  private async flushInternal(): Promise<void> {
    if (!this.gzip || this.pending.size === 0) return;
    const now = Date.now();
    const eligible: Array<{ key: string; record: NormalizedMarketData }> = [];
    const lines: string[] = [];
    for (const [key, record] of this.pending) {
      const last = this.lastWrittenAt.get(key) ?? 0;
      if (now - last < this.sampleIntervalMs) continue;
      eligible.push({ key, record });
      lines.push(JSON.stringify(record));
    }
    if (lines.length === 0) return;

    const today = this.segmentKey(now);
    if (today !== this.activeDay) {
      await this.closeActiveFile();
      await this.openDay(today);
      await this.cleanupExpired();
    }

    const payload = `${lines.join("\n")}\n`;
    await new Promise<void>((resolve, reject) => {
      const gzip = this.gzip!;
      let callbackDone = false;
      let drainDone = true;
      let settled = false;
      const finish = () => {
        if (!settled && callbackDone && drainDone) {
          settled = true;
          gzip.off("error", onError);
          resolve();
        }
      };
      const onError = (error: Error) => {
        if (!settled) {
          settled = true;
          reject(error);
        }
      };
      gzip.once("error", onError);
      const accepted = gzip.write(payload, error => {
        if (error) return onError(error);
        callbackDone = true;
        finish();
      });
      if (!accepted) {
        drainDone = false;
        gzip.once("drain", () => {
          drainDone = true;
          finish();
        });
      }
    });

    for (const item of eligible) {
      // Do not delete a newer observation that arrived while gzip was writing.
      if (this.pending.get(item.key) === item.record) this.pending.delete(item.key);
      this.lastWrittenAt.set(item.key, now);
    }
    // Bound the timestamp map if instruments are delisted for a long time.
    if (this.lastWrittenAt.size > 20000) {
      const cutoff = now - this.retentionDays * 86400000;
      for (const [key, ts] of this.lastWrittenAt) {
        if (ts < cutoff) this.lastWrittenAt.delete(key);
      }
    }
  }

  private segmentKey(timestamp: number): string {
    return new Date(timestamp).toISOString().slice(0, 13).replace("T", "-");
  }

  private async openDay(day: string): Promise<void> {
    const filename = `market-${day}.jsonl.gz`;
    const filepath = path.join(this.directory, filename);
    const output = createWriteStream(filepath, { flags: "a" });
    const gzip = createGzip({ level: zlibConstants.Z_BEST_SPEED });
    gzip.on("error", error => output.destroy(error));
    output.on("error", error => gzip.destroy(error));
    gzip.pipe(output);
    await new Promise<void>((resolve, reject) => {
      output.once("open", () => resolve());
      output.once("error", reject);
    });
    this.output = output;
    this.gzip = gzip;
    this.activeDay = day;
  }

  private async closeActiveFile(): Promise<void> {
    const gzip = this.gzip;
    const output = this.output;
    this.gzip = null;
    this.output = null;
    this.activeDay = "";
    if (!gzip || !output) return;
    await new Promise<void>((resolve, reject) => {
      output.once("error", reject);
      output.once("close", resolve);
      gzip.end();
    });
  }

  private async cleanupExpired(): Promise<void> {
    if (this.retentionDays <= 0) return;
    const cutoff = Date.now() - this.retentionDays * 86400000;
    const names = await readdir(this.directory).catch(() => [] as string[]);
    await Promise.all(names
      .filter(name => /^market-\d{4}-\d{2}-\d{2}-\d{2}\.jsonl\.gz$/.test(name))
      .filter(name => {
        const segment = name.slice(7, 20);
        const timestamp = Date.parse(`${segment.slice(0, 10)}T${segment.slice(11, 13)}:00:00.000Z`);
        return Number.isFinite(timestamp) && timestamp < cutoff;
      })
      .map(name => unlink(path.join(this.directory, name)).catch(() => undefined)));
  }

  async close(): Promise<void> {
    if (this.closed) return;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    await this.flush();
    // Force-write the most recent coalesced value for every key at shutdown.
    for (const key of this.pending.keys()) this.lastWrittenAt.delete(key);
    await this.flush();
    this.closed = true;
    await this.closeActiveFile();
  }
}

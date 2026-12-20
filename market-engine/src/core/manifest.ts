import { readFile, writeFile, mkdir, rename, rm } from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";

export interface ManifestEntry {
  file: string;
  type: "latest" | "history";
  node_id: string;
  created_at: number;
  size_bytes: number;
  sha256: string;
}

export interface Manifest {
  schema_version: "1.0.0";
  updated_at: number;
  entries: ManifestEntry[];
}

export class ManifestManager {
  private manifest: Manifest = {
    schema_version: "1.0.0",
    updated_at: Date.now(),
    entries: []
  };

  constructor(
    private readonly filepath: string,
    private readonly maxHistoryEntries = 500
  ) {}

  async load(): Promise<void> {
    try {
      const parsed = JSON.parse(await readFile(this.filepath, "utf8")) as Partial<Manifest>;
      const entries = Array.isArray(parsed.entries) ? parsed.entries : [];
      this.manifest = {
        schema_version: "1.0.0",
        updated_at: Number(parsed.updated_at) || Date.now(),
        entries: entries.filter((entry): entry is ManifestEntry =>
          !!entry && typeof entry.file === "string" &&
          (entry.type === "latest" || entry.type === "history") &&
          typeof entry.created_at === "number")
      };
      this.pruneHistory();
    } catch {
      this.manifest = { schema_version: "1.0.0", updated_at: Date.now(), entries: [] };
    }
  }

  async add(file: string, type: "latest" | "history", nodeId: string, content: Buffer): Promise<void> {
    const entry: ManifestEntry = {
      file,
      type,
      node_id: nodeId,
      created_at: Date.now(),
      size_bytes: content.length,
      sha256: createHash("sha256").update(content).digest("hex")
    };

    if (type === "latest") {
      // Latest files are mutable pointers: replace the existing entry for this path.
      this.manifest.entries = this.manifest.entries.filter(item => !(item.type === "latest" && item.file === file));
    } else {
      // Re-adding the same history path updates its metadata rather than duplicating it.
      this.manifest.entries = this.manifest.entries.filter(item => !(item.type === "history" && item.file === file));
    }
    this.manifest.entries.push(entry);
    this.pruneHistory();
    this.manifest.updated_at = Date.now();
  }

  private pruneHistory(): void {
    const latestByPath = new Map<string, ManifestEntry>();
    for (const entry of this.manifest.entries.filter(item => item.type === "latest")) {
      const existing = latestByPath.get(entry.file);
      if (!existing || entry.created_at > existing.created_at) latestByPath.set(entry.file, entry);
    }
    const latest = [...latestByPath.values()];
    const history = this.manifest.entries
      .filter(entry => entry.type === "history")
      .sort((a, b) => b.created_at - a.created_at)
      .slice(0, Math.max(0, this.maxHistoryEntries));
    this.manifest.entries = [...latest, ...history];
  }

  async save(): Promise<void> {
    await mkdir(path.dirname(this.filepath), { recursive: true });
    const temporaryFile = `${this.filepath}.tmp`;
    await writeFile(temporaryFile, JSON.stringify(this.manifest, null, 2), "utf8");
    try {
      await rename(temporaryFile, this.filepath);
    } catch {
      // Windows may reject replacing an existing destination on some filesystems.
      await rm(this.filepath, { force: true });
      await rename(temporaryFile, this.filepath);
    }
  }

  get(): Manifest {
    return structuredClone(this.manifest);
  }
}

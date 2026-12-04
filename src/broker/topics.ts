// Topics and their partitions on disk:
//
//   <data>/topics.json            name -> id, partition count, config
//   <data>/<topic>-<partition>/   one Log per partition

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { Log, type LogConfig } from "../log/log.js";

export interface TopicConfig {
  retentionMs?: number;
  retentionBytes?: number;
  segmentBytes?: number;
}

export interface Topic {
  name: string;
  id: Buffer;
  internal: boolean;
  partitions: Log[];
  config: TopicConfig;
}

// Kafka's rule: up to 249 characters of [a-zA-Z0-9._-], and not "." or ".."
export function validTopicName(name: string): boolean {
  return name.length > 0 && name.length <= 249 && /^[a-zA-Z0-9._-]+$/.test(name) && name !== "." && name !== "..";
}

const CONFIG_KEYS: Record<string, keyof TopicConfig> = {
  "retention.ms": "retentionMs",
  "retention.bytes": "retentionBytes",
  "segment.bytes": "segmentBytes",
};

export function parseTopicConfigs(configs: { name: string; value: string | null }[]): TopicConfig | string {
  const out: TopicConfig = {};
  for (const c of configs) {
    const key = CONFIG_KEYS[c.name];
    if (!key) return `unsupported config ${c.name}`;
    const n = Number(c.value);
    if (c.value === null || !Number.isInteger(n) || (key === "segmentBytes" ? n < 1024 : n < -1)) return `bad value for ${c.name}`;
    out[key] = n;
  }
  return out;
}

interface Stored {
  [name: string]: { id: string; partitions: number; internal?: boolean; config: TopicConfig };
}

export class Topics {
  readonly byName = new Map<string, Topic>();
  private file: string;

  constructor(readonly dir: string, private base: Partial<LogConfig>) {
    fs.mkdirSync(dir, { recursive: true });
    this.file = path.join(dir, "topics.json");
    let stored: Stored = {};
    try {
      stored = JSON.parse(fs.readFileSync(this.file, "utf8"));
    } catch {}
    for (const [name, t] of Object.entries(stored)) {
      this.open(name, Buffer.from(t.id, "hex"), t.partitions, t.config, !!t.internal);
    }
  }

  private logConfig(c: TopicConfig): Partial<LogConfig> {
    return {
      ...this.base,
      ...(c.retentionMs !== undefined && { retentionMs: c.retentionMs }),
      ...(c.retentionBytes !== undefined && { retentionBytes: c.retentionBytes }),
      ...(c.segmentBytes !== undefined && { segmentBytes: c.segmentBytes }),
    };
  }

  private open(name: string, id: Buffer, count: number, config: TopicConfig, internal: boolean): Topic {
    const partitions: Log[] = [];
    for (let i = 0; i < count; i++) partitions.push(Log.open(path.join(this.dir, `${name}-${i}`), this.logConfig(config)));
    const t: Topic = { name, id, internal, partitions, config };
    this.byName.set(name, t);
    return t;
  }

  private save(): void {
    const out: Stored = {};
    for (const t of this.byName.values()) {
      out[t.name] = { id: t.id.toString("hex"), partitions: t.partitions.length, internal: t.internal || undefined, config: t.config };
    }
    const tmp = this.file + ".tmp";
    fs.writeFileSync(tmp, JSON.stringify(out, null, 2));
    fs.renameSync(tmp, this.file);
  }

  get(name: string): Topic | undefined {
    return this.byName.get(name);
  }

  partition(name: string, index: number): Log | undefined {
    return this.byName.get(name)?.partitions[index];
  }

  create(name: string, partitions: number, config: TopicConfig = {}, internal = false): Topic {
    if (this.byName.has(name)) throw new Error(`topic ${name} exists`);
    // a directory left behind by a topic deleted while the broker was down
    for (let i = 0; i < partitions; i++) fs.rmSync(path.join(this.dir, `${name}-${i}`), { recursive: true, force: true });
    const t = this.open(name, crypto.randomBytes(16), partitions, config, internal);
    this.save();
    return t;
  }

  async delete(name: string): Promise<void> {
    const t = this.byName.get(name);
    if (!t) return;
    this.byName.delete(name);
    this.save();
    await Promise.all(t.partitions.map((p) => p.destroy()));
  }

  enforceRetention(): number {
    let n = 0;
    for (const t of this.byName.values()) for (const p of t.partitions) n += p.enforceRetention();
    return n;
  }

  async close(): Promise<void> {
    await Promise.all([...this.byName.values()].flatMap((t) => t.partitions.map((p) => p.close())));
  }
}

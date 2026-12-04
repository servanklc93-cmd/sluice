// Committed consumer offsets, kept the way Kafka keeps them: as records in an
// internal topic (__consumer_offsets), replayed into memory on start. Every
// so often the whole table is written as one checkpoint record and the
// segments before it are dropped, so the topic doesn't grow forever.

import { buildBatch, peekBatch, recordsOf } from "../log/batch.js";
import type { Log } from "../log/log.js";

export interface Committed { offset: number; metadata: string | null; leaderEpoch: number }

const CHECKPOINT = "__checkpoint__";

export class OffsetStore {
  // group -> "topic\0partition" -> committed
  private table = new Map<string, Map<string, Committed>>();
  private sinceCheckpoint = 0;

  constructor(private log: Log, private checkpointEvery = 20000) {
    for (const { buf, info } of log.batches()) {
      for (const r of recordsOf(buf, info)) {
        const key = r.key!.toString();
        if (key === CHECKPOINT) {
          this.table = new Map();
          for (const [g, entries] of JSON.parse(r.value!.toString()) as [string, [string, Committed][]][]) {
            this.table.set(g, new Map(entries));
          }
          this.sinceCheckpoint = 0;
          continue;
        }
        const [group, topic, partition] = JSON.parse(key) as [string, string, number];
        this.apply(group, topic, partition, r.value ? JSON.parse(r.value.toString()) : null);
        this.sinceCheckpoint++;
      }
    }
  }

  private apply(group: string, topic: string, partition: number, c: Committed | null): void {
    let g = this.table.get(group);
    if (!g) this.table.set(group, (g = new Map()));
    const k = `${topic}\0${partition}`;
    if (c) g.set(k, c);
    else g.delete(k);
    if (g.size === 0) this.table.delete(group);
  }

  get(group: string, topic: string, partition: number): Committed | undefined {
    return this.table.get(group)?.get(`${topic}\0${partition}`);
  }

  // everything a group has committed, by topic
  all(group: string): Map<string, Map<number, Committed>> {
    const out = new Map<string, Map<number, Committed>>();
    for (const [k, c] of this.table.get(group) ?? []) {
      const [topic, p] = k.split("\0");
      if (!out.has(topic)) out.set(topic, new Map());
      out.get(topic)!.set(Number(p), c);
    }
    return out;
  }

  // Writes the commits; resolves once they're on disk.
  async commit(group: string, entries: { topic: string; partition: number; committed: Committed }[]): Promise<void> {
    if (entries.length === 0) return;
    const batch = buildBatch(entries.map((e) => ({
      key: JSON.stringify([group, e.topic, e.partition]),
      value: JSON.stringify(e.committed),
    })));
    this.log.append([{ buf: batch, info: peekBatch(batch, 0)! }]);
    for (const e of entries) this.apply(group, e.topic, e.partition, e.committed);
    this.sinceCheckpoint += entries.length;
    await this.log.flush();
    if (this.sinceCheckpoint >= this.checkpointEvery) await this.checkpoint();
  }

  // forget a deleted topic
  async dropTopic(topic: string): Promise<void> {
    const gone: { group: string; partition: number }[] = [];
    for (const [group, g] of this.table) for (const k of g.keys()) {
      const [t, p] = k.split("\0");
      if (t === topic) gone.push({ group, partition: Number(p) });
    }
    if (gone.length === 0) return;
    const batch = buildBatch(gone.map((x) => ({ key: JSON.stringify([x.group, topic, x.partition]), value: null })));
    this.log.append([{ buf: batch, info: peekBatch(batch, 0)! }]);
    for (const x of gone) this.apply(x.group, topic, x.partition, null);
    await this.log.flush();
  }

  async checkpoint(): Promise<void> {
    const snapshot = [...this.table].map(([g, m]) => [g, [...m]]);
    const batch = buildBatch([{ key: CHECKPOINT, value: JSON.stringify(snapshot) }]);
    const at = this.log.append([{ buf: batch, info: peekBatch(batch, 0)! }]);
    await this.log.flush();
    this.sinceCheckpoint = 0;
    this.log.dropBefore(at);
  }
}
